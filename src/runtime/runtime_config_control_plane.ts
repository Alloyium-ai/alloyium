import { createHash, randomUUID } from 'node:crypto'
import { SQL, type ReservedSQL } from 'bun'
import { readdirSync } from 'node:fs'
import { basename, join } from 'node:path'
import { isCredentialMaterial, runtimeConfigErrorCode } from './runtime_config_import_credentials.ts'
import {
  canonicalJson,
  RuntimeConfigApplicationDiagnostic,
  snapshotSha256,
  validateRuntimeConfigPublication,
  type ConfigProvenance,
  type MigrationMode,
  type RuntimeAclRule,
  type RuntimeConfigEntry,
  type RuntimeConfigSnapshot,
  type RuntimeProject,
  missingRegisteredSurfaces,
} from './runtime_config_plane.ts'
import {
  RedisRuntimeConfigProjection,
  type ProjectionDrift,
  type ProjectionPublishResult,
} from './runtime_config_projection.ts'
import {
  authorizeRuntimeConfigAdmin,
  type RuntimeConfigAdminRequest,
} from './runtime_config_admin_auth.ts'

export type RevisionState = 'draft' | 'validated' | 'committed' | 'active' | 'superseded' | 'failed'

export type RuntimeRevisionMetadata = {
  deployment_id: string
  revision: number
  parent_revision: number | null
  rollback_of_revision?: number
  state: RevisionState
  actor_id: string
  reason: string
  source_release?: string
  source_commit?: string
  request_id: string
  created_at: string
  validated_at?: string
  committed_at?: string
  activated_at?: string
  snapshot_sha256?: string
  failure_code?: string
  validated_content_sha256?: string
  artifact_digests?: Record<string, string>
}

export type RuntimeRevisionDocument = {
  metadata: RuntimeRevisionMetadata
  freshness: RuntimeConfigSnapshot['freshness']
  migration: RuntimeConfigSnapshot['migration']
  config: RuntimeConfigEntry[]
  projects: RuntimeProject[]
  acl_rules: RuntimeAclRule[]
  snapshot?: RuntimeConfigSnapshot
}

export type BeginRevisionInput = {
  deployment_id: string
  actor_id: string
  reason: string
  source_release?: string
  source_commit?: string
  artifact_digests?: Record<string, string>
  request_id?: string
  initial_freshness?: RuntimeConfigSnapshot['freshness']
  initial_project_registry_mode?: MigrationMode
  rollback_of_revision?: number
  clone_revision?: number
}

export type CommitResult = {
  revision: number
  snapshot_sha256: string
  committed: true
  projected: boolean
  projection?: ProjectionPublishResult
  projection_error?: string
}

export type ProjectionOutboxJob = {
  deployment_id: string
  revision: number
  expected_parent_revision: number | null
  attempt_count: number
  snapshot: RuntimeConfigSnapshot
}

export type ProjectionQueueResult = {
  revision: number
  snapshot_sha256: string
  queued: true
}

export interface RuntimeConfigRevisionRepository {
  begin(input: BeginRevisionInput): Promise<RuntimeRevisionMetadata>
  read(deploymentId: string, revision: number): Promise<RuntimeRevisionDocument | null>
  current(deploymentId: string): Promise<{ committed_revision: number | null; active_revision: number | null }>
  putConfig(deploymentId: string, revision: number, entry: RuntimeConfigEntry): Promise<void>
  removeConfig(deploymentId: string, revision: number, entryId: string): Promise<boolean>
  putProject(deploymentId: string, revision: number, project: RuntimeProject): Promise<void>
  removeProject(deploymentId: string, revision: number, projectId: string): Promise<boolean>
  putAclRule(deploymentId: string, revision: number, rule: RuntimeAclRule): Promise<void>
  removeAclRule(deploymentId: string, revision: number, ruleId: string): Promise<boolean>
  setMigrationMode(deploymentId: string, revision: number, surface: string | null, mode: MigrationMode): Promise<void>
  setFreshness(deploymentId: string, revision: number, freshness: RuntimeConfigSnapshot['freshness']): Promise<void>
  markValidated(deploymentId: string, revision: number, at: string): Promise<string>
  markCommitted(snapshot: RuntimeConfigSnapshot, actorId: string, reason: string): Promise<void>
  markActive(snapshot: RuntimeConfigSnapshot, projection: ProjectionPublishResult, actorId: string, reason: string, claimedBy: string): Promise<void>
  markProjectionFailure(deploymentId: string, revision: number, code: string, claimedBy: string, retryAt?: string): Promise<void>
  claimProjection(deploymentId: string, workerId: string, leaseExpiresAt: string, now: string): Promise<ProjectionOutboxJob | null>
  requestProjection(deploymentId: string, revision: number, actorId: string, reason: string, requestId: string): Promise<void>
}

export class RuntimeConfigCompiler {
  compile(document: RuntimeRevisionDocument, committedAt: string, publication?: RuntimeConfigSnapshot['publication']): RuntimeConfigSnapshot {
    const snapshot: RuntimeConfigSnapshot = {
      schema: 'alloyium.runtime-config.v1',
      deployment_id: document.metadata.deployment_id,
      revision: document.metadata.revision,
      parent_revision: document.metadata.parent_revision,
      ...(document.metadata.rollback_of_revision != null
        ? { rollback_of_revision: document.metadata.rollback_of_revision }
        : {}),
      committed_at: committedAt,
      publication: publication ?? {
        actor_id: document.metadata.actor_id,
        reason: document.metadata.reason,
        request_id: document.metadata.request_id,
        ...(document.metadata.source_release ? { source_release: document.metadata.source_release } : {}),
        ...(document.metadata.source_commit ? { source_commit: document.metadata.source_commit } : {}),
        artifact_digests: { ...(document.metadata.artifact_digests ?? {}) },
      },
      freshness: { ...document.freshness },
      migration: {
        project_registry: document.migration.project_registry,
        surfaces: Object.fromEntries(Object.entries(document.migration.surfaces).sort(([a], [b]) => a.localeCompare(b))),
      },
      config: [...document.config].sort(compareConfig),
      projects: [...document.projects].map(normalizeProject).sort((a, b) => a.project_id.localeCompare(b.project_id)),
      acl_rules: [...document.acl_rules].sort((a, b) => a.rule_id.localeCompare(b.rule_id)),
    }
    const errors = validateRuntimeConfigPublication(snapshot)
    // A compiled revision contains stored rows, including names controlled by the database.
    if (errors.length) throw new RuntimeConfigValidationError(validationDiagnosticErrors(errors))
    return snapshot
  }
}

export type SurfacePinOptions = { allowMissingSurfaces?: boolean }

/** Registered surfaces `surfaces` leaves unpinned; throws `<code>:<ids>` unless allowed. */
function assertSurfacesPinned(surfaces: Readonly<Record<string, unknown>> | null | undefined, options: SurfacePinOptions, code: 'revision_missing_surfaces' | 'rollback_missing_surfaces'): string[] {
  const missing = missingRegisteredSurfaces(surfaces)
  if (missing.length && !options.allowMissingSurfaces) throw new RuntimeConfigApplicationDiagnostic(code, missing.join(','))
  return missing
}

export class RuntimeConfigValidationError extends Error {
  constructor(readonly errors: string[]) {
    super(`runtime_config_validation_failed:${errors.join(',')}`)
    this.name = 'RuntimeConfigValidationError'
  }
}

export class RuntimeConfigAdminService {
  constructor(
    private readonly repository: RuntimeConfigRevisionRepository,
    private readonly projection: RedisRuntimeConfigProjection,
    private readonly compiler = new RuntimeConfigCompiler(),
    private readonly nowMs: () => number = Date.now,
  ) {}

  begin(request: RuntimeConfigAdminRequest, input: Omit<BeginRevisionInput, 'actor_id' | 'reason' | 'request_id'>): Promise<RuntimeRevisionMetadata> {
    this.authorize(request, input.deployment_id, 'runtime-config.revision.begin')
    return this.repository.begin({
      ...input,
      actor_id: request.principal.subject_id,
      reason: request.reason,
      request_id: request.request_id,
    })
  }

  putConfig(request: RuntimeConfigAdminRequest, deploymentId: string, revision: number, entry: RuntimeConfigEntry): Promise<void> {
    this.authorize(request, deploymentId, 'runtime-config.config.write')
    return this.repository.putConfig(deploymentId, revision, withAuthenticatedProvenance(entry, request))
  }

  removeConfig(request: RuntimeConfigAdminRequest, deploymentId: string, revision: number, entryId: string): Promise<boolean> {
    this.authorize(request, deploymentId, 'runtime-config.config.write')
    return this.repository.removeConfig(deploymentId, revision, entryId)
  }

  putProject(request: RuntimeConfigAdminRequest, deploymentId: string, revision: number, project: RuntimeProject): Promise<void> {
    this.authorize(request, deploymentId, 'runtime-config.project.write')
    return this.repository.putProject(deploymentId, revision, withAuthenticatedProvenance(project, request))
  }

  removeProject(request: RuntimeConfigAdminRequest, deploymentId: string, revision: number, projectId: string): Promise<boolean> {
    this.authorize(request, deploymentId, 'runtime-config.project.write')
    return this.repository.removeProject(deploymentId, revision, projectId)
  }

  putAclRule(request: RuntimeConfigAdminRequest, deploymentId: string, revision: number, rule: RuntimeAclRule): Promise<void> {
    this.authorize(request, deploymentId, 'runtime-config.acl.write')
    return this.repository.putAclRule(deploymentId, revision, withAuthenticatedProvenance(rule, request))
  }

  removeAclRule(request: RuntimeConfigAdminRequest, deploymentId: string, revision: number, ruleId: string): Promise<boolean> {
    this.authorize(request, deploymentId, 'runtime-config.acl.write')
    return this.repository.removeAclRule(deploymentId, revision, ruleId)
  }

  setMigrationMode(request: RuntimeConfigAdminRequest, deploymentId: string, revision: number, surface: string | null, mode: MigrationMode): Promise<void> {
    this.authorize(request, deploymentId, 'runtime-config.migration.write')
    return this.repository.setMigrationMode(deploymentId, revision, surface, mode)
  }

  setFreshness(request: RuntimeConfigAdminRequest, deploymentId: string, revision: number, freshness: RuntimeConfigSnapshot['freshness']): Promise<void> {
    this.authorize(request, deploymentId, 'runtime-config.freshness.write')
    return this.repository.setFreshness(deploymentId, revision, freshness)
  }

  /**
   * Validate a draft. A surface absent from a committed snapshot denies at request time, so a
   * draft that leaves a registered surface unpinned is refused here, in the service, before
   * the repository marks it validated. `allowMissingSurfaces` states that a partial draft is
   * intended; the CLI sets it from `--allow-missing-surfaces` only.
   */
  async validate(request: RuntimeConfigAdminRequest, deploymentId: string, revision: number, options: SurfacePinOptions = {}): Promise<{ valid: true; snapshot_sha256: string; errors: []; missing_surfaces: string[] }> {
    this.authorize(request, deploymentId, 'runtime-config.revision.validate')
    const draft = await requiredRevision(this.repository, deploymentId, revision)
    const missing = assertSurfacesPinned(draft.migration.surfaces, options, 'revision_missing_surfaces')
    const hash = await this.repository.markValidated(deploymentId, revision, isoNow(this.nowMs))
    return { valid: true, snapshot_sha256: hash, errors: [], missing_surfaces: missing }
  }

  async commit(request: RuntimeConfigAdminRequest, deploymentId: string, revision: number): Promise<CommitResult> {
    this.authorize(request, deploymentId, 'runtime-config.revision.commit')
    const document = await requiredRevision(this.repository, deploymentId, revision)
    if (document.snapshot?.publication.request_id === request.request_id && ['committed', 'active'].includes(document.metadata.state)) {
      const hash = document.metadata.snapshot_sha256 ?? snapshotSha256(document.snapshot)
      return document.metadata.state === 'active'
        ? {
          revision,
          snapshot_sha256: hash,
          committed: true,
          projected: true,
          projection: {
            revision,
            snapshot_sha256: hash,
            activated_at: document.metadata.activated_at ?? document.snapshot.committed_at,
            idempotent: true,
          },
        }
        : { revision, snapshot_sha256: hash, committed: true, projected: false,
          projection_error: document.metadata.failure_code
            ? runtimeConfigErrorCode(document.metadata.failure_code) ?? 'projection_failed' : 'projection_pending' }
    }
    if (document.metadata.state !== 'validated') throw new Error('runtime_config_revision_not_validated')
    const committedAt = isoNow(this.nowMs)
    const snapshot = this.compiler.compile(document, committedAt, {
      actor_id: request.principal.subject_id,
      reason: request.reason,
      request_id: request.request_id,
      ...(document.metadata.source_release ? { source_release: document.metadata.source_release } : {}),
      ...(document.metadata.source_commit ? { source_commit: document.metadata.source_commit } : {}),
      artifact_digests: { ...(document.metadata.artifact_digests ?? {}) },
    })
    await this.repository.markCommitted(snapshot, request.principal.subject_id, request.reason)
    return {
      revision,
      snapshot_sha256: snapshotSha256(snapshot),
      committed: true,
      projected: false,
      projection_error: 'projection_pending',
    }
  }

  async rebuild(request: RuntimeConfigAdminRequest, deploymentId: string, revision?: number): Promise<ProjectionQueueResult> {
    this.authorize(request, deploymentId, 'runtime-config.projection.rebuild')
    const state = await this.repository.current(deploymentId)
    const selected = revision ?? state.committed_revision
    if (selected == null) throw new Error('runtime_config_no_committed_revision')
    if (selected !== state.committed_revision) throw new Error('runtime_config_rebuild_requires_current_committed_revision')
    const document = await requiredRevision(this.repository, deploymentId, selected)
    const snapshot = document.snapshot
    if (!snapshot || !['committed', 'active', 'superseded', 'failed'].includes(document.metadata.state)) {
      throw new Error('runtime_config_revision_not_committed')
    }
    await this.repository.requestProjection(deploymentId, selected, request.principal.subject_id, request.reason, request.request_id)
    return { revision: selected, snapshot_sha256: snapshotSha256(snapshot), queued: true }
  }

  /** Clone and commit an older revision. The same surface-pin rule as `validate` applies. */
  async rollback(request: RuntimeConfigAdminRequest, input: Omit<BeginRevisionInput, 'actor_id' | 'reason' | 'request_id' | 'clone_revision' | 'rollback_of_revision'> & { source_revision: number }, options: SurfacePinOptions = {}): Promise<CommitResult> {
    this.authorize(request, input.deployment_id, 'runtime-config.revision.rollback')
    const source = await requiredRevision(this.repository, input.deployment_id, input.source_revision)
    if (!source.snapshot) throw new Error('runtime_config_rollback_source_not_committed')
    assertSurfacesPinned(source.snapshot.migration.surfaces, options, 'rollback_missing_surfaces')
    const draft = await this.repository.begin({
      ...input,
      actor_id: request.principal.subject_id,
      reason: request.reason,
      request_id: request.request_id,
      clone_revision: input.source_revision,
      rollback_of_revision: input.source_revision,
    })
    await this.repository.markValidated(input.deployment_id, draft.revision, isoNow(this.nowMs))
    return this.commit(request, input.deployment_id, draft.revision)
  }

  inspect(request: RuntimeConfigAdminRequest, deploymentId: string, revision: number): Promise<RuntimeRevisionDocument | null> {
    this.authorize(request, deploymentId, 'runtime-config.revision.read')
    return this.repository.read(deploymentId, revision)
  }

  async inspectProjection(request: RuntimeConfigAdminRequest, deploymentId: string): Promise<ProjectionDrift & { active_revision: number | null }> {
    this.authorize(request, deploymentId, 'runtime-config.projection.read')
    const state = await this.repository.current(deploymentId)
    return {
      ...(await this.projection.inspectDrift(state.committed_revision)),
      active_revision: state.active_revision,
    }
  }

  private authorize(request: RuntimeConfigAdminRequest, deploymentId: string, capability: string): void {
    authorizeRuntimeConfigAdmin(request, deploymentId, capability, this.nowMs())
  }
}

type SqlExecutor = {
  unsafe(query: string, values?: unknown[]): Promise<any[]>
  begin<T>(callback: (sql: SqlExecutor) => Promise<T>): Promise<T>
}

export type MigrationApplyResult = { applied: string[]; skipped: string[] }

const MIGRATION_FILE_RE = /^(\d{10}_[a-z0-9_]+)\.sql$/

/** The migration id a file records: its base name without `.sql`. Refuses another shape. */
export function migrationIdFromPath(path: string): string {
  const match = MIGRATION_FILE_RE.exec(basename(path))
  if (!match || basename(path).length > 255) {
    const name = basename(path)
    if (!/^[a-zA-Z0-9_.-]{1,255}$/.test(name)) throw new Error('runtime_config_failed')
    throw new RuntimeConfigApplicationDiagnostic('runtime_config_migration_file_name_invalid', name)
  }
  return match[1]
}

/** Migration file paths in a directory, in name order (the order the ids sort in). */
export function listMigrationFiles(dir: string): string[] {
  return readdirSync(dir).filter((name) => MIGRATION_FILE_RE.test(name)).sort().map((name) => join(dir, name))
}

export class PostgresRuntimeConfigRepository implements RuntimeConfigRevisionRepository {
  readonly sql: SQL

  constructor(databaseUrl: string | URL | SQL) {
    this.sql = typeof databaseUrl === 'string' || databaseUrl instanceof URL ? new SQL(databaseUrl) : databaseUrl
  }

  /**
   * Apply one migration file, unless `schema_migration` already records its id.
   *
   * A recorded file is skipped, never re-run: a later migration may have dropped or replaced
   * objects the earlier file creates (`CREATE OR REPLACE` plus `GRANT`), so re-running the
   * earlier file would bring them back. For the same reason a file whose id sorts before an
   * already recorded id is refused (`runtime_config_migration_out_of_order`). A change to an
   * applied file needs a new migration file.
   *
   * Bun refuses a multi-statement file on a pooled client with
   * `Only use sql.begin, sql.reserved or max: 1`, so the file runs on one reserved
   * connection. Every migration file opens with `BEGIN` and closes with `COMMIT`; on a
   * failure the connection is rolled back before it returns to the pool, so no aborted
   * transaction leaks into the next borrower.
   */
  async migrate(path: string): Promise<MigrationApplyResult> {
    const localPaths = listMigrationFiles(join(import.meta.dir, '../..', 'migrations'))
    return this.withReservedConnection((reserved) => applyMigrationFiles(reserved, [path], localPaths))
  }

  /** Apply every migration file in `dir` in name order with the rules of `migrate`. */
  async migrateAll(dir: string): Promise<MigrationApplyResult> {
    const paths = listMigrationFiles(dir)
    return this.withReservedConnection((reserved) => applyMigrationFiles(reserved, paths, paths))
  }

  private async withReservedConnection<T>(work: (reserved: ReservedSQL) => Promise<T>): Promise<T> {
    const reserved = await this.sql.reserve()
    let reusable = true
    try {
      return await work(reserved)
    } catch (error) {
      // A failed file leaves its transaction open and aborted on this connection. Roll it
      // back before the connection returns to the pool. ROLLBACK outside a transaction is a
      // warning, not an error, so the original failure is the one that propagates.
      try {
        // Migration files use the simple-query protocol. Keep rollback on that protocol
        // so it does not depend on a prepared statement after a failed command batch.
        await reserved.unsafe('ROLLBACK').simple()
      } catch (rollbackError) {
        // A failed rollback cannot prove the connection is clean. Discard it rather
        // than lending an aborted transaction to the next migration or pool close.
        reusable = false
        await reserved.close()
        throw new AggregateError([error, rollbackError], `runtime_config_migration_rollback_failed:${error instanceof Error ? error.message : String(error)}`)
      }
      throw error
    } finally {
      // Release is asynchronous in Bun. Pool close must not race reservation cleanup.
      if (reusable) await reserved.release()
    }
  }

  close(): Promise<void> { return this.sql.close() }

  async begin(input: BeginRevisionInput): Promise<RuntimeRevisionMetadata> {
    validateBegin(input)
    const requestId = input.request_id ?? randomUUID()
    // One transaction: a parent change between the digest read and the insert rolls the draft back.
    const row = await (this.sql as unknown as SqlExecutor).begin(async (tx) => {
      const parent = input.artifact_digests ? null : await readParentArtifactDigests(tx, input.deployment_id, requestId)
      const created = first(await query(tx, `SELECT * FROM alloyium_runtime_config.author_begin_revision(
        $1,$2,$3,$4,$5,$6,$7,$8,$9::jsonb,$10,$11,$12::alloyium_runtime_config.migration_mode
      )`, [
        input.deployment_id, input.actor_id, input.reason, requestId,
        input.clone_revision ?? null, input.rollback_of_revision ?? null,
        input.source_release ?? null, input.source_commit ?? null,
        input.artifact_digests ?? parent?.artifact_digests ?? {},
        input.initial_freshness?.authorization_stale_after_ms ?? null,
        input.initial_freshness?.configuration_stale_after_ms ?? null,
        input.initial_project_registry_mode ?? null,
      ]))
      if (created && parent && !parent.replay && numberOrNull(created.parent_revision) !== parent.revision) {
        throw new Error('runtime_config_active_revision_changed')
      }
      return created
    })
    if (!row) throw new Error('runtime_config_deployment_missing')
    return metadataFromRevisionRow(row)
  }

  async read(deploymentId: string, revision: number): Promise<RuntimeRevisionDocument | null> {
    return (this.sql as unknown as SqlExecutor).begin((tx) => readRevisionDocument(tx, deploymentId, revision))
  }

  async current(deploymentId: string): Promise<{ committed_revision: number | null; active_revision: number | null }> {
    const row = first(await query(this.sql as unknown as SqlExecutor, `SELECT committed_revision, active_revision FROM alloyium_runtime_config.deployment WHERE deployment_id=$1`, [deploymentId]))
    return { committed_revision: numberOrNull(row?.committed_revision), active_revision: numberOrNull(row?.active_revision) }
  }

  async putConfig(deploymentId: string, revision: number, entry: RuntimeConfigEntry): Promise<void> {
    assertItemValid('config', entry, deploymentId, revision)
    await this.mutableWrite(deploymentId, revision, `INSERT INTO alloyium_runtime_config.config_entry
      (deployment_id, revision, entry_id, config_key, config_value, subject_pattern, target_pattern, valid_from, valid_until, actor_id, reason, source_ref, recorded_at)
      VALUES ($1,$2,$3,$4,$5::text::jsonb,$6,$7,$8,$9,$10,$11,$12,$13)
      ON CONFLICT (deployment_id, revision, entry_id) DO UPDATE SET
        config_key=EXCLUDED.config_key, config_value=EXCLUDED.config_value, subject_pattern=EXCLUDED.subject_pattern,
        target_pattern=EXCLUDED.target_pattern, valid_from=EXCLUDED.valid_from, valid_until=EXCLUDED.valid_until,
        actor_id=EXCLUDED.actor_id, reason=EXCLUDED.reason, source_ref=EXCLUDED.source_ref, recorded_at=EXCLUDED.recorded_at`, [
      deploymentId, revision, entry.entry_id, entry.key, JSON.stringify(entry.value ?? null), entry.subject_pattern ?? '*', entry.target_pattern ?? '*',
      entry.valid_from ?? null, entry.valid_until ?? null, entry.provenance.actor_id, entry.provenance.reason, entry.provenance.source_ref ?? null, entry.provenance.recorded_at,
    ])
  }

  removeConfig(deploymentId: string, revision: number, entryId: string): Promise<boolean> {
    return this.mutableDelete(deploymentId, revision, `DELETE FROM alloyium_runtime_config.config_entry WHERE deployment_id=$1 AND revision=$2 AND entry_id=$3 RETURNING entry_id`, [deploymentId, revision, entryId])
  }

  async putProject(deploymentId: string, revision: number, project: RuntimeProject): Promise<void> {
    assertItemValid('project', project, deploymentId, revision)
    await this.mutableWrite(deploymentId, revision, `INSERT INTO alloyium_runtime_config.project_registry
      (deployment_id, revision, project_id, external_id, project_name, repository_url, base_ref, branch_policy_ref, workspace_selector, role_access, enabled, valid_from, valid_until, actor_id, reason, source_ref, recorded_at)
      VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17)
      ON CONFLICT (deployment_id, revision, project_id) DO UPDATE SET
        external_id=EXCLUDED.external_id, project_name=EXCLUDED.project_name, repository_url=EXCLUDED.repository_url,
        base_ref=EXCLUDED.base_ref, branch_policy_ref=EXCLUDED.branch_policy_ref, workspace_selector=EXCLUDED.workspace_selector, role_access=EXCLUDED.role_access,
        enabled=EXCLUDED.enabled, valid_from=EXCLUDED.valid_from, valid_until=EXCLUDED.valid_until,
        actor_id=EXCLUDED.actor_id, reason=EXCLUDED.reason, source_ref=EXCLUDED.source_ref, recorded_at=EXCLUDED.recorded_at`, [
      deploymentId, revision, project.project_id, project.external_id ?? null, project.name, project.repo_url, project.base_ref,
      project.policy_ref, project.workspace_selector, toPgTextArray(project.role_access), project.enabled, project.valid_from ?? null, project.valid_until ?? null,
      project.provenance.actor_id, project.provenance.reason, project.provenance.source_ref ?? null, project.provenance.recorded_at,
    ])
  }

  removeProject(deploymentId: string, revision: number, projectId: string): Promise<boolean> {
    return this.mutableDelete(deploymentId, revision, `DELETE FROM alloyium_runtime_config.project_registry WHERE deployment_id=$1 AND revision=$2 AND project_id=$3 RETURNING project_id`, [deploymentId, revision, projectId])
  }

  async putAclRule(deploymentId: string, revision: number, rule: RuntimeAclRule): Promise<void> {
    assertItemValid('acl', rule, deploymentId, revision)
    await this.mutableWrite(deploymentId, revision, `INSERT INTO alloyium_runtime_config.acl_rule
      (deployment_id, revision, rule_id, subject_pattern, target_pattern, capability_pattern, effect, valid_from, valid_until, actor_id, reason, source_ref, recorded_at)
      VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)
      ON CONFLICT (deployment_id, revision, rule_id) DO UPDATE SET
        subject_pattern=EXCLUDED.subject_pattern, target_pattern=EXCLUDED.target_pattern, capability_pattern=EXCLUDED.capability_pattern,
        effect=EXCLUDED.effect, valid_from=EXCLUDED.valid_from, valid_until=EXCLUDED.valid_until,
        actor_id=EXCLUDED.actor_id, reason=EXCLUDED.reason, source_ref=EXCLUDED.source_ref, recorded_at=EXCLUDED.recorded_at`, [
      deploymentId, revision, rule.rule_id, rule.subject_pattern, rule.target_pattern, rule.capability_pattern, rule.effect,
      rule.valid_from ?? null, rule.valid_until ?? null, rule.provenance.actor_id, rule.provenance.reason, rule.provenance.source_ref ?? null, rule.provenance.recorded_at,
    ])
  }

  removeAclRule(deploymentId: string, revision: number, ruleId: string): Promise<boolean> {
    return this.mutableDelete(deploymentId, revision, `DELETE FROM alloyium_runtime_config.acl_rule WHERE deployment_id=$1 AND revision=$2 AND rule_id=$3 RETURNING rule_id`, [deploymentId, revision, ruleId])
  }

  async setMigrationMode(deploymentId: string, revision: number, surface: string | null, mode: MigrationMode): Promise<void> {
    if (surface == null) {
      await this.mutableWrite(deploymentId, revision, `UPDATE alloyium_runtime_config.runtime_policy SET project_registry_mode=$3 WHERE deployment_id=$1 AND revision=$2`, [deploymentId, revision, mode])
      return
    }
    await this.mutableWrite(deploymentId, revision, `INSERT INTO alloyium_runtime_config.migration_surface (deployment_id,revision,surface,mode)
      VALUES ($1,$2,$3,$4) ON CONFLICT (deployment_id,revision,surface) DO UPDATE SET mode=EXCLUDED.mode`, [deploymentId, revision, surface, mode])
  }

  setFreshness(deploymentId: string, revision: number, freshness: RuntimeConfigSnapshot['freshness']): Promise<void> {
    return this.mutableWrite(deploymentId, revision, `UPDATE alloyium_runtime_config.runtime_policy
      SET authorization_stale_after_ms=$3, configuration_stale_after_ms=$4 WHERE deployment_id=$1 AND revision=$2`, [deploymentId, revision, freshness.authorization_stale_after_ms, freshness.configuration_stale_after_ms])
  }

  async markValidated(deploymentId: string, revision: number, at: string): Promise<string> {
    return (this.sql as unknown as SqlExecutor).begin(async (tx) => {
      const doc = await readRevisionDocument(tx, deploymentId, revision)
      if (!doc || !['draft', 'validated'].includes(doc.metadata.state)) throw new Error('runtime_config_revision_not_mutable')
      const snapshot = new RuntimeConfigCompiler().compile(doc, doc.metadata.created_at)
      const canonical = canonicalContent(snapshot)
      const updated = first(await query(tx, `SELECT alloyium_runtime_config.author_validate_revision($1,$2,$3,$4) AS content_sha256`, [deploymentId, revision, at, canonical]))
      if (!updated?.content_sha256) throw new Error('runtime_config_validation_conflict')
      return String(updated.content_sha256)
    })
  }

  async markCommitted(snapshot: RuntimeConfigSnapshot, actorId: string, reason: string): Promise<void> {
    await (this.sql as unknown as SqlExecutor).begin(async (tx) => {
      const locked = await readRevisionDocument(tx, snapshot.deployment_id, snapshot.revision)
      if (!locked || locked.metadata.state !== 'validated') throw new Error('runtime_config_revision_not_validated')
      const current = new RuntimeConfigCompiler().compile(locked, snapshot.committed_at, snapshot.publication)
      if (snapshotSha256(current) !== snapshotSha256(snapshot)) throw new Error('runtime_config_commit_content_changed')
      if (locked.metadata.validated_content_sha256 !== contentSha256(snapshot)) throw new Error('runtime_config_validation_stale')
      const row = first(await query(tx, `SELECT alloyium_runtime_config.author_commit_revision($1,$2,$3,$4) AS snapshot_sha256`, [
        canonicalJson(snapshot), canonicalContent(snapshot), actorId, reason,
      ]))
      if (String(row?.snapshot_sha256 ?? '') !== snapshotSha256(snapshot)) throw new Error('runtime_config_commit_hash_mismatch')
    })
  }

  async markActive(snapshot: RuntimeConfigSnapshot, projection: ProjectionPublishResult, actorId: string, reason: string, claimedBy: string): Promise<void> {
    await (this.sql as unknown as SqlExecutor).begin(async (tx) => {
      await activateProjectionReceipt(tx, snapshot, projection, actorId, reason, claimedBy)
    })
  }

  async markProjectionFailure(deploymentId: string, revision: number, code: string, claimedBy: string, retryAt?: string): Promise<void> {
    await query(this.sql as unknown as SqlExecutor, `SELECT alloyium_runtime_config.record_projection_failure($1,$2,$3,$4,$5)`, [
      deploymentId, revision, code, retryAt ?? null, claimedBy,
    ])
  }

  async claimProjection(deploymentId: string, workerId: string, leaseExpiresAt: string, now: string): Promise<ProjectionOutboxJob | null> {
    if (typeof deploymentId !== 'string' || !/^[a-z0-9][a-z0-9._-]{0,127}$/.test(deploymentId)) throw new Error('runtime_config_projection_deployment_scope_invalid')
    if (!/^[a-z0-9][a-z0-9._:-]{0,191}$/i.test(workerId)) throw new Error('runtime_config_projector_id_invalid')
    const row = await (this.sql as unknown as SqlExecutor).begin(async (tx) => {
      const claimed = first(await query(tx, `SELECT * FROM alloyium_runtime_config.claim_projection($1,$2,$3,$4)`, [deploymentId, workerId, leaseExpiresAt, now]))
      // Fail closed: a claim that returns a deployment other than the requested
      // scope must never reach the publisher or the active pointer of that foreign deployment.
      // The check throws inside the transaction, so the claim rolls back: the foreign row is not
      // left 'projecting' under this worker, and nothing is recorded against that deployment.
      if (claimed && String(claimed.deployment_id) !== deploymentId) throw new Error('runtime_config_projection_deployment_scope_mismatch')
      return claimed
    })
    if (!row) return null
    const snapshot = jsonValue(row.snapshot) as RuntimeConfigSnapshot
    if (!snapshot || snapshot.deployment_id !== String(row.deployment_id) || snapshot.revision !== Number(row.revision)) {
      throw new Error('runtime_config_projection_snapshot_invalid')
    }
    return {
      deployment_id: String(row.deployment_id),
      revision: Number(row.revision),
      expected_parent_revision: numberOrNull(row.expected_parent_revision),
      attempt_count: Number(row.attempt_count),
      snapshot,
    }
  }

  async requestProjection(deploymentId: string, revision: number, actorId: string, reason: string, requestId: string): Promise<void> {
    await query(this.sql as unknown as SqlExecutor, `SELECT alloyium_runtime_config.author_request_projection_rebuild($1,$2,$3,$4,$5)`, [
      deploymentId, revision, actorId, reason, requestId,
    ])
  }

  private async mutableWrite(deploymentId: string, revision: number, statement: string, values: unknown[]): Promise<void> {
    await (this.sql as unknown as SqlExecutor).begin(async (tx) => {
      await query(tx, `SELECT alloyium_runtime_config.author_invalidate_revision($1,$2)`, [deploymentId, revision])
      await query(tx, statement, values)
    })
  }

  private async mutableDelete(deploymentId: string, revision: number, statement: string, values: unknown[]): Promise<boolean> {
    return (this.sql as unknown as SqlExecutor).begin(async (tx) => {
      await query(tx, `SELECT alloyium_runtime_config.author_invalidate_revision($1,$2)`, [deploymentId, revision])
      const rows = await query(tx, statement, values)
      return rows.length > 0
    })
  }
}

async function recordedMigrationIds(reserved: ReservedSQL): Promise<string[]> {
  const exists = await reserved.unsafe(`SELECT to_regclass('alloyium_runtime_config.schema_migration') IS NOT NULL AS present`)
  if (!exists[0]?.present) return []
  const rows = await reserved.unsafe(`SELECT migration_id FROM alloyium_runtime_config.schema_migration ORDER BY migration_id`)
  return rows.map((row: any) => String(row.migration_id))
}

async function applyMigrationFiles(reserved: ReservedSQL, paths: readonly string[], localPaths: readonly string[]): Promise<MigrationApplyResult> {
  // A server value is displayable only after exact membership in this independent local
  // list. Grammar, prefixes and credential heuristics cannot establish that trust.
  const localIds = new Map(localPaths.map(path => {
    const id = migrationIdFromPath(path)
    return [id, id] as const
  }))
  const result: MigrationApplyResult = { applied: [], skipped: [] }
  for (const path of paths) {
    const id = migrationIdFromPath(path)
    const recorded = await recordedMigrationIds(reserved)
    if (recorded.includes(id)) { result.skipped.push(id); continue }
    const later = recorded.filter((known) => known > id)
    if (later.length) {
      const laterId = localIds.get(later[later.length - 1]) ?? '<unknown migration>'
      throw new RuntimeConfigApplicationDiagnostic('runtime_config_migration_out_of_order', `${id}:after:${laterId}`)
    }
    await reserved.file(path)
    if (!(await recordedMigrationIds(reserved)).includes(id)) throw new RuntimeConfigApplicationDiagnostic('runtime_config_migration_not_recorded', id)
    result.applied.push(id)
  }
  return result
}

export class MemoryRuntimeConfigRepository implements RuntimeConfigRevisionRepository {
  private readonly documents = new Map<string, RuntimeRevisionDocument>()
  private readonly state = new Map<string, { next: number; committed: number | null; active: number | null }>()
  private readonly requests = new Map<string, RuntimeRevisionMetadata>()
  private readonly outbox = new Map<string, { state: 'pending' | 'projecting' | 'projected' | 'failed'; attemptCount: number; nextAttemptAt: string; claimedBy?: string; claimExpiresAt?: string }>()

  constructor(private readonly nowMs: () => number = Date.now) {}

  async begin(input: BeginRevisionInput): Promise<RuntimeRevisionMetadata> {
    validateBegin(input)
    const requestKey = `${input.deployment_id}:${input.request_id ?? ''}`
    const existing = input.request_id ? this.requests.get(requestKey) : undefined
    if (existing) {
      if (existing.actor_id !== input.actor_id || existing.reason !== input.reason) throw new Error('runtime_config_request_id_conflict')
      return structuredClone(existing)
    }
    const state = this.state.get(input.deployment_id) ?? { next: 0, committed: null, active: null }
    if (state.committed !== state.active) throw new Error('runtime_config_projection_pending')
    const revision = state.next + 1
    const cloneRevision = input.clone_revision ?? state.active
    const source = cloneRevision == null ? null : this.documents.get(key(input.deployment_id, cloneRevision))
    if (cloneRevision != null && !source) throw new Error('runtime_config_clone_source_missing')
    if (!source && (!input.initial_freshness || !input.initial_project_registry_mode)) throw new Error('runtime_config_initial_policy_required')
    // A draft inherits the digests of its parent, the active revision.
    const artifactDigests = input.artifact_digests
      ?? (state.active == null ? undefined : this.documents.get(key(input.deployment_id, state.active))?.metadata.artifact_digests)
    const metadata: RuntimeRevisionMetadata = {
      deployment_id: input.deployment_id,
      revision,
      parent_revision: state.active,
      ...(input.rollback_of_revision != null ? { rollback_of_revision: input.rollback_of_revision } : {}),
      state: 'draft', actor_id: input.actor_id, reason: input.reason,
      ...(input.source_release ? { source_release: input.source_release } : {}),
      ...(input.source_commit ? { source_commit: input.source_commit } : {}),
      ...(artifactDigests ? { artifact_digests: structuredClone(artifactDigests) } : {}),
      request_id: input.request_id ?? randomUUID(), created_at: new Date().toISOString(),
    }
    const document: RuntimeRevisionDocument = source
      ? cloneDocument(source, metadata)
      : {
        metadata,
        freshness: { ...input.initial_freshness! },
        migration: { project_registry: input.initial_project_registry_mode!, surfaces: {} },
        config: [], projects: [], acl_rules: [],
      }
    this.documents.set(key(input.deployment_id, revision), document)
    this.state.set(input.deployment_id, { ...state, next: revision })
    this.requests.set(`${input.deployment_id}:${metadata.request_id}`, structuredClone(metadata))
    return structuredClone(metadata)
  }

  async read(deploymentId: string, revision: number): Promise<RuntimeRevisionDocument | null> {
    const found = this.documents.get(key(deploymentId, revision))
    return found ? structuredClone(found) : null
  }

  async current(deploymentId: string): Promise<{ committed_revision: number | null; active_revision: number | null }> {
    const value = this.state.get(deploymentId)
    return { committed_revision: value?.committed ?? null, active_revision: value?.active ?? null }
  }

  putConfig(deploymentId: string, revision: number, entry: RuntimeConfigEntry): Promise<void> { return this.put(deploymentId, revision, 'config', entry, 'entry_id') }
  removeConfig(deploymentId: string, revision: number, entryId: string): Promise<boolean> { return this.remove(deploymentId, revision, 'config', 'entry_id', entryId) }
  putProject(deploymentId: string, revision: number, project: RuntimeProject): Promise<void> { return this.put(deploymentId, revision, 'projects', project, 'project_id') }
  removeProject(deploymentId: string, revision: number, projectId: string): Promise<boolean> { return this.remove(deploymentId, revision, 'projects', 'project_id', projectId) }
  putAclRule(deploymentId: string, revision: number, rule: RuntimeAclRule): Promise<void> { return this.put(deploymentId, revision, 'acl_rules', rule, 'rule_id') }
  removeAclRule(deploymentId: string, revision: number, ruleId: string): Promise<boolean> { return this.remove(deploymentId, revision, 'acl_rules', 'rule_id', ruleId) }

  async setMigrationMode(deploymentId: string, revision: number, surface: string | null, mode: MigrationMode): Promise<void> {
    const doc = this.mutable(deploymentId, revision)
    if (surface == null) doc.migration.project_registry = mode
    else doc.migration.surfaces[surface] = mode
  }

  async setFreshness(deploymentId: string, revision: number, freshness: RuntimeConfigSnapshot['freshness']): Promise<void> {
    const doc = this.mutable(deploymentId, revision)
    doc.freshness = { ...freshness }
  }

  async markValidated(deploymentId: string, revision: number, at: string): Promise<string> {
    const doc = this.mutable(deploymentId, revision)
    const hash = contentSha256(new RuntimeConfigCompiler().compile(doc, doc.metadata.created_at))
    doc.metadata.state = 'validated'; doc.metadata.validated_at = at; doc.metadata.validated_content_sha256 = hash
    return hash
  }

  async markCommitted(snapshot: RuntimeConfigSnapshot): Promise<void> {
    const doc = this.documents.get(key(snapshot.deployment_id, snapshot.revision))
    if (!doc || doc.metadata.state !== 'validated') throw new Error('runtime_config_revision_not_validated')
    if (doc.metadata.validated_content_sha256 !== contentSha256(snapshot)) throw new Error('runtime_config_validation_stale')
    const state = this.requiredState(snapshot.deployment_id)
    if (state.active !== snapshot.parent_revision || state.committed !== snapshot.parent_revision) {
      throw new Error('runtime_config_parent_conflict')
    }
    doc.snapshot = structuredClone(snapshot)
    doc.metadata.state = 'committed'; doc.metadata.committed_at = snapshot.committed_at; doc.metadata.snapshot_sha256 = snapshotSha256(snapshot)
    state.committed = snapshot.revision
    this.outbox.set(key(snapshot.deployment_id, snapshot.revision), { state: 'pending', attemptCount: 0, nextAttemptAt: new Date(0).toISOString() })
  }

  async markActive(snapshot: RuntimeConfigSnapshot, projection: ProjectionPublishResult, _actorId: string, _reason: string, claimedBy: string): Promise<void> {
    const outbox = this.outbox.get(key(snapshot.deployment_id, snapshot.revision))
    if (!claimedBy) throw new Error('runtime_config_projection_claim_required')
    if (!outbox || outbox.state !== 'projecting' || outbox.claimedBy !== claimedBy
      || Date.parse(outbox.claimExpiresAt ?? '') <= this.nowMs()) throw new Error('runtime_config_projection_claim_lost')
    const state = this.requiredState(snapshot.deployment_id)
    if (state.active !== snapshot.parent_revision && state.active !== snapshot.revision) throw new Error('runtime_config_activation_receipt_conflict')
    if (state.active !== snapshot.revision && state.committed !== snapshot.revision) throw new Error('runtime_config_activation_receipt_conflict')
    if (state.active != null && state.active !== snapshot.revision) {
      const previous = this.documents.get(key(snapshot.deployment_id, state.active))
      if (previous) previous.metadata.state = 'superseded'
    }
    const doc = this.documents.get(key(snapshot.deployment_id, snapshot.revision))!
    doc.metadata.state = 'active'; doc.metadata.activated_at = projection.activated_at; delete doc.metadata.failure_code
    state.active = snapshot.revision
    if (outbox) { outbox.state = 'projected'; delete outbox.claimedBy; delete outbox.claimExpiresAt }
  }

  async markProjectionFailure(deploymentId: string, revision: number, code: string, claimedBy: string, retryAt?: string): Promise<void> {
    const doc = this.documents.get(key(deploymentId, revision))
    if (!doc) throw new Error('runtime_config_revision_missing')
    const outbox = this.outbox.get(key(deploymentId, revision))
    if (!claimedBy) throw new Error('runtime_config_projection_claim_required')
    if (!outbox || outbox.state !== 'projecting' || outbox.claimedBy !== claimedBy
      || Date.parse(outbox.claimExpiresAt ?? '') <= this.nowMs()) throw new Error('runtime_config_projection_claim_lost')
    outbox.state = 'failed'
    if (retryAt) outbox.nextAttemptAt = retryAt
    delete outbox.claimedBy
    delete outbox.claimExpiresAt
    doc.metadata.failure_code = code
  }

  async claimProjection(deploymentId: string, workerId: string, leaseExpiresAt: string, now: string): Promise<ProjectionOutboxJob | null> {
    if (typeof deploymentId !== 'string' || !/^[a-z0-9][a-z0-9._-]{0,127}$/.test(deploymentId)) throw new Error('runtime_config_projection_deployment_scope_invalid')
    if (Date.parse(leaseExpiresAt) <= Date.parse(now)) throw new Error('runtime_config_projection_lease_invalid')
    for (const [outboxKey, outbox] of [...this.outbox.entries()].sort(([a], [b]) => a.localeCompare(b))) {
      const [rowDeploymentId, revisionRaw] = outboxKey.split(':')
      if (rowDeploymentId !== deploymentId) continue
      const revision = Number(revisionRaw)
      const state = this.state.get(deploymentId)
      const doc = this.documents.get(outboxKey)
      if (!state || !doc?.snapshot || state.committed !== revision || (state.active !== doc.snapshot.parent_revision && state.active !== revision)) continue
      const due = (outbox.state === 'pending' || outbox.state === 'failed') && Date.parse(outbox.nextAttemptAt) <= Date.parse(now)
      const abandoned = outbox.state === 'projecting' && Date.parse(outbox.claimExpiresAt ?? '') <= Date.parse(now)
      if (!due && !abandoned) continue
      outbox.state = 'projecting'; outbox.attemptCount++; outbox.claimedBy = workerId; outbox.claimExpiresAt = leaseExpiresAt
      return {
        deployment_id: rowDeploymentId,
        revision,
        expected_parent_revision: doc.snapshot.parent_revision,
        attempt_count: outbox.attemptCount,
        snapshot: structuredClone(doc.snapshot),
      }
    }
    return null
  }

  async requestProjection(deploymentId: string, revision: number, _actorId: string, _reason: string, _requestId: string): Promise<void> {
    const state = this.requiredState(deploymentId)
    const document = this.documents.get(key(deploymentId, revision))
    if (state.committed !== revision || !document?.snapshot) throw new Error('runtime_config_rebuild_requires_current_committed_revision')
    this.outbox.set(key(deploymentId, revision), {
      state: 'pending', attemptCount: this.outbox.get(key(deploymentId, revision))?.attemptCount ?? 0,
      nextAttemptAt: new Date(0).toISOString(),
    })
  }

  private async put(deploymentId: string, revision: number, collection: 'config' | 'projects' | 'acl_rules', item: any, idKey: string): Promise<void> {
    assertItemValid(collection === 'projects' ? 'project' : collection === 'acl_rules' ? 'acl' : 'config', item, deploymentId, revision)
    const doc = this.mutable(deploymentId, revision)
    const list = doc[collection] as any[]
    const index = list.findIndex((candidate) => candidate[idKey] === item[idKey])
    if (index >= 0) list[index] = structuredClone(item); else list.push(structuredClone(item))
  }

  private async remove(deploymentId: string, revision: number, collection: 'config' | 'projects' | 'acl_rules', idKey: string, id: string): Promise<boolean> {
    const doc = this.mutable(deploymentId, revision)
    const list = doc[collection] as any[]
    const index = list.findIndex((candidate) => candidate[idKey] === id)
    if (index < 0) return false
    list.splice(index, 1); return true
  }

  private mutable(deploymentId: string, revision: number): RuntimeRevisionDocument {
    const doc = this.documents.get(key(deploymentId, revision))
    if (!doc || !['draft', 'validated'].includes(doc.metadata.state)) throw new Error('runtime_config_revision_not_mutable')
    doc.metadata.state = 'draft'; delete doc.metadata.validated_at; delete doc.metadata.validated_content_sha256
    return doc
  }

  private requiredState(deploymentId: string) {
    const state = this.state.get(deploymentId)
    if (!state) throw new Error('runtime_config_deployment_missing')
    return state
  }
}

function compareConfig(a: RuntimeConfigEntry, b: RuntimeConfigEntry): number {
  return a.key.localeCompare(b.key) || a.entry_id.localeCompare(b.entry_id)
}

function normalizeProject(project: RuntimeProject): RuntimeProject {
  return { ...project, role_access: [...new Set(project.role_access)].sort() }
}

function withAuthenticatedProvenance<T extends RuntimeConfigEntry | RuntimeProject | RuntimeAclRule>(
  value: T,
  request: RuntimeConfigAdminRequest,
): T {
  return {
    ...value,
    provenance: {
      actor_id: request.principal.subject_id,
      reason: request.reason,
      ...(value.provenance?.source_ref ? { source_ref: value.provenance.source_ref } : {}),
      recorded_at: new Date().toISOString(),
    },
  }
}

async function requiredRevision(repository: RuntimeConfigRevisionRepository, deploymentId: string, revision: number): Promise<RuntimeRevisionDocument> {
  const document = await repository.read(deploymentId, revision)
  if (!document) throw new Error('runtime_config_revision_missing')
  return document
}

function contentSha256(snapshot: RuntimeConfigSnapshot): string {
  return createHash('sha256').update(canonicalContent(snapshot)).digest('hex')
}

function canonicalContent(snapshot: RuntimeConfigSnapshot): string {
  const { committed_at: _committedAt, publication: _publication, ...content } = snapshot
  return canonicalJson(content)
}

function validateBegin(input: BeginRevisionInput): void {
  if (!/^[a-z0-9][a-z0-9._-]{0,127}$/.test(input.deployment_id)) throw new Error('bad_deployment_id')
  if (!/^[a-z0-9][a-z0-9._-]{0,127}$/.test(input.actor_id)) throw new Error('bad_actor_id')
  if (!input.reason.trim() || input.reason.length > 2000) throw new Error('bad_reason')
  if (input.source_commit && !/^[a-f0-9]{40,64}$/.test(input.source_commit)) throw new Error('bad_source_commit')
  for (const [name, digest] of Object.entries(input.artifact_digests ?? {})) {
    if (!/^[a-z0-9][a-z0-9._-]{0,127}$/.test(name) || !/^[a-f0-9]{64}$/.test(digest)) throw new Error('bad_artifact_digest')
  }
}

function assertItemValid(kind: 'config' | 'project' | 'acl', item: RuntimeConfigEntry | RuntimeProject | RuntimeAclRule, deploymentId: string, revision: number): void {
  // This snapshot contains only the item supplied in this call, never stored rows.
  const snapshot: RuntimeConfigSnapshot = {
    schema: 'alloyium.runtime-config.v1',
    deployment_id: deploymentId,
    revision,
    parent_revision: null,
    committed_at: new Date(0).toISOString(),
    publication: { actor_id: 'validator', reason: 'validate', request_id: randomUUID(), artifact_digests: {} },
    freshness: { authorization_stale_after_ms: 0, configuration_stale_after_ms: 0 },
    migration: { project_registry: 'shadow', surfaces: {} },
    config: kind === 'config' ? [item as RuntimeConfigEntry] : [],
    projects: kind === 'project' ? [normalizeProject(item as RuntimeProject)] : [],
    acl_rules: kind === 'acl' ? [item as RuntimeAclRule] : [],
  }
  const errors = validateRuntimeConfigPublication(snapshot)
  const id = kind === 'config' ? (item as RuntimeConfigEntry).entry_id
    : kind === 'project' ? (item as RuntimeProject).project_id : (item as RuntimeAclRule).rule_id
  if (errors.length) throw new RuntimeConfigValidationError(validationDiagnosticErrors(errors, id))
}

/** Keep only a safe id from the current item; stored names and arbitrary paths stay masked. */
function validationDiagnosticErrors(errors: string[], callerId?: string): string[] {
  const safeCallerId = typeof callerId === 'string'
    && /^[a-z0-9][a-z0-9._-]{0,127}$/.test(callerId)
    && !isCredentialMaterial(callerId, 'value', true)
  const callerTails = new Set(safeCallerId ? [callerId,
    ...['config', 'config_subject', 'config_target', 'project', 'acl', 'acl_subject', 'acl_target', 'acl_capability']
      .map(label => `${label}:${callerId}`)] : [])
  return errors.map((error, index) => {
    const colon = error.indexOf(':')
    if (colon < 0 || callerTails.has(error.slice(colon + 1))) return error
    return `${error.slice(0, colon)}:<key#${index}>`
  })
}

function documentFromRows(revision: any, policy: any, surfaces: any[], config: any[], projects: any[], rules: any[]): RuntimeRevisionDocument {
  const metadata = metadataFromRevisionRow(revision)
  return {
    metadata,
    freshness: { authorization_stale_after_ms: Number(policy.authorization_stale_after_ms), configuration_stale_after_ms: Number(policy.configuration_stale_after_ms) },
    migration: { project_registry: String(policy.project_registry_mode) as MigrationMode, surfaces: Object.fromEntries(surfaces.map((row) => [String(row.surface), String(row.mode) as MigrationMode])) },
    config: config.map((row) => ({ entry_id: String(row.entry_id), key: String(row.config_key), value: jsonValue(row.config_value), ...(String(row.subject_pattern) !== '*' ? { subject_pattern: String(row.subject_pattern) } : {}), ...(String(row.target_pattern) !== '*' ? { target_pattern: String(row.target_pattern) } : {}), ...validity(row), provenance: provenance(row) })),
    projects: projects.map((row) => ({ project_id: String(row.project_id), ...(row.external_id != null ? { external_id: Number(row.external_id) } : {}), name: String(row.project_name), repo_url: String(row.repository_url), base_ref: String(row.base_ref), workspace_selector: String(row.workspace_selector), policy_ref: String(row.branch_policy_ref), role_access: Array.isArray(row.role_access) ? row.role_access.map(String) : [], enabled: row.enabled === true, ...validity(row), provenance: provenance(row) })),
    acl_rules: rules.map((row) => ({ rule_id: String(row.rule_id), subject_pattern: String(row.subject_pattern), target_pattern: String(row.target_pattern), capability_pattern: String(row.capability_pattern), effect: String(row.effect) as 'allow' | 'deny', ...validity(row), provenance: provenance(row) })),
    ...(revision.snapshot ? { snapshot: jsonValue(revision.snapshot) as RuntimeConfigSnapshot } : {}),
  }
}

function metadataFromRevisionRow(revision: any): RuntimeRevisionMetadata {
  return {
    deployment_id: String(revision.deployment_id), revision: Number(revision.revision), parent_revision: numberOrNull(revision.parent_revision),
    ...(revision.rollback_of_revision != null ? { rollback_of_revision: Number(revision.rollback_of_revision) } : {}),
    state: String(revision.state) as RevisionState, actor_id: String(revision.actor_id), reason: String(revision.reason),
    ...(revision.source_release ? { source_release: String(revision.source_release) } : {}),
    ...(revision.source_commit ? { source_commit: String(revision.source_commit) } : {}),
    ...(revision.artifact_digests ? { artifact_digests: jsonValue(revision.artifact_digests) as Record<string, string> } : {}),
    request_id: String(revision.request_id), created_at: iso(revision.created_at),
    ...(revision.validated_at ? { validated_at: iso(revision.validated_at) } : {}),
    ...(revision.committed_at ? { committed_at: iso(revision.committed_at) } : {}),
    ...(revision.activated_at ? { activated_at: iso(revision.activated_at) } : {}),
    ...(revision.snapshot_sha256 ? { snapshot_sha256: String(revision.snapshot_sha256) } : {}),
    ...(revision.validated_content_sha256 ? { validated_content_sha256: String(revision.validated_content_sha256) } : {}),
    ...(revision.failure_code ? { failure_code: String(revision.failure_code) } : {}),
  }
}

/**
 * The artifact digests that a new draft inherits: those of its parent, the active revision.
 * A `begin` without digests must keep them; an empty default erased them.
 * `replay` marks a request id that already has a revision, which `begin` returns unchanged.
 */
async function readParentArtifactDigests(
  sql: SqlExecutor,
  deploymentId: string,
  requestId: string,
): Promise<{ revision: number | null; artifact_digests: Record<string, string>; replay: boolean }> {
  const row = first(await query(sql, `SELECT d.active_revision, r.artifact_digests,
      EXISTS (SELECT 1 FROM alloyium_runtime_config.revision x
        WHERE x.deployment_id = d.deployment_id AND x.request_id = $2::uuid) AS replay
    FROM alloyium_runtime_config.deployment d
    LEFT JOIN alloyium_runtime_config.revision r ON r.deployment_id = d.deployment_id AND r.revision = d.active_revision
    WHERE d.deployment_id = $1`, [deploymentId, requestId]))
  return {
    revision: numberOrNull(row?.active_revision),
    artifact_digests: (row?.artifact_digests ? jsonValue(row.artifact_digests) : {}) as Record<string, string>,
    replay: row?.replay === true,
  }
}

async function readRevisionDocument(
  sql: SqlExecutor,
  deploymentId: string,
  revision: number,
): Promise<RuntimeRevisionDocument | null> {
  const row = first(await query(sql, `SELECT * FROM alloyium_runtime_config.revision
    WHERE deployment_id=$1 AND revision=$2`, [deploymentId, revision]))
  if (!row) return null
  const policy = await query(sql, `SELECT * FROM alloyium_runtime_config.runtime_policy WHERE deployment_id=$1 AND revision=$2`, [deploymentId, revision])
  if (!policy[0]) throw new Error('runtime_config_policy_missing')
  const surfaces = await query(sql, `SELECT surface, mode FROM alloyium_runtime_config.migration_surface WHERE deployment_id=$1 AND revision=$2 ORDER BY surface`, [deploymentId, revision])
  const config = await query(sql, `SELECT *, config_value::text AS config_value FROM alloyium_runtime_config.config_entry WHERE deployment_id=$1 AND revision=$2 ORDER BY entry_id`, [deploymentId, revision])
  const projects = await query(sql, `SELECT * FROM alloyium_runtime_config.project_registry WHERE deployment_id=$1 AND revision=$2 ORDER BY project_id`, [deploymentId, revision])
  const rules = await query(sql, `SELECT * FROM alloyium_runtime_config.acl_rule WHERE deployment_id=$1 AND revision=$2 ORDER BY rule_id`, [deploymentId, revision])
  return documentFromRows(row, policy[0], surfaces, config, projects, rules)
}

function provenance(row: any): ConfigProvenance {
  return { actor_id: String(row.actor_id), reason: String(row.reason), ...(row.source_ref ? { source_ref: String(row.source_ref) } : {}), recorded_at: iso(row.recorded_at) }
}

function validity(row: any): { valid_from?: string; valid_until?: string } {
  return { ...(row.valid_from ? { valid_from: iso(row.valid_from) } : {}), ...(row.valid_until ? { valid_until: iso(row.valid_until) } : {}) }
}

async function activateProjectionReceipt(
  tx: SqlExecutor,
  snapshot: RuntimeConfigSnapshot,
  projection: ProjectionPublishResult,
  actorId: string,
  reason: string,
  claimedBy: string,
): Promise<void> {
  await query(tx, `SELECT alloyium_runtime_config.record_projection_success($1,$2,$3,$4,$5,$6,$7,$8,$9)`, [
    snapshot.deployment_id,
    snapshot.revision,
    projection.snapshot_sha256,
    projection.activated_at,
    actorId,
    reason,
    snapshot.publication.request_id,
    projection.idempotent,
    claimedBy,
  ])
}

function cloneDocument(source: RuntimeRevisionDocument, metadata: RuntimeRevisionMetadata): RuntimeRevisionDocument {
  return { metadata, freshness: structuredClone(source.freshness), migration: structuredClone(source.migration), config: structuredClone(source.config), projects: structuredClone(source.projects), acl_rules: structuredClone(source.acl_rules) }
}

/**
 * Render a JS string array as a PostgreSQL array literal for a `text[]` bind.
 * Bun sends a JS array as a bare string, which Postgres rejects with
 * `malformed array literal`. Every element is quoted and escaped, so `,`, `"`,
 * `\\`, and `{}` in a role name cannot break out of the literal.
 */
export function toPgTextArray(values: readonly string[]): string {
  return `{${values.map((value) => `"${String(value).replaceAll('\\', '\\\\').replaceAll('"', '\\"')}"`).join(',')}}`
}

function query(sql: SqlExecutor, statement: string, values: unknown[] = []): Promise<any[]> { return sql.unsafe(statement, values) }
function first(rows: any[]): any | null { return rows[0] ?? null }
function numberOrNull(value: unknown): number | null { return value == null ? null : Number(value) }
function key(deploymentId: string, revision: number): string { return `${deploymentId}:${revision}` }
function jsonValue(value: unknown): unknown { return typeof value === 'string' ? JSON.parse(value) : value }
function iso(value: unknown): string { return value instanceof Date ? value.toISOString() : new Date(String(value)).toISOString() }
function isoNow(nowMs: () => number): string { return new Date(nowMs()).toISOString() }
