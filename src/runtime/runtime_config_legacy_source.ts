import { readFileSync } from 'node:fs'
import { isAbsolute, resolve } from 'node:path'
import {
  RUNTIME_CONFIG_SNAPSHOT_SCHEMA,
  bindDirectRequester,
  evaluateAcl,
  validateRuntimeConfigSnapshot,
  type RuntimeConfigSnapshot,
} from './runtime_config_plane.ts'
import { isCodexRealtimeSessionPeer } from '../codex/codex_peer_routing.ts'

export const RUNTIME_CONFIG_LEGACY_IMPORT_SCHEMA = 'alloyium.runtime-config.legacy-import.v1' as const
export const DEFAULT_RUNTIME_CONFIG_LEGACY_SOURCE_FILE = 'config/local-runtime-config.seed.json'

export type RuntimeConfigLegacySource = {
  source_ref: string
  source_path: string
  snapshot: RuntimeConfigSnapshot
}

export function runtimeConfigLegacySourceRef(
  env: Record<string, string | undefined> = process.env,
): string {
  const value = env.RUNTIME_CONFIG_LEGACY_SOURCE_FILE?.trim() || DEFAULT_RUNTIME_CONFIG_LEGACY_SOURCE_FILE
  if (!value || value.length > 1024 || /[\0\r\n]/.test(value)) {
    throw new Error('runtime_config_legacy_source_ref_invalid')
  }
  return value
}

export function loadRuntimeConfigLegacySource(
  sourceRef = runtimeConfigLegacySourceRef(),
  baseDir = resolve(import.meta.dir, '../..'),
): RuntimeConfigLegacySource {
  const sourcePath = isAbsolute(sourceRef) ? sourceRef : resolve(baseDir, sourceRef)
  let document: any
  try {
    document = JSON.parse(readFileSync(sourcePath, 'utf8'))
  } catch (error) {
    throw new Error(`runtime_config_legacy_source_unreadable:${error instanceof Error ? error.message : String(error)}`)
  }
  if (document?.schema !== RUNTIME_CONFIG_LEGACY_IMPORT_SCHEMA) {
    throw new Error('runtime_config_legacy_source_bad_schema')
  }
  if (!Array.isArray(document.config) || !Array.isArray(document.projects) || !Array.isArray(document.acl_rules)) {
    throw new Error('runtime_config_legacy_source_bad_collections')
  }
  const snapshot: RuntimeConfigSnapshot = {
    schema: RUNTIME_CONFIG_SNAPSHOT_SCHEMA,
    deployment_id: 'legacy-source',
    revision: 0,
    parent_revision: null,
    committed_at: '2026-08-30T19:55:00.000Z',
    publication: {
      actor_id: 'release-policy',
      reason: 'Validated legacy import source.',
      request_id: '00000000-0000-4000-8000-000000000000',
      source_release: sourceRef,
      artifact_digests: {},
    },
    config: document.config,
    projects: document.projects,
    acl_rules: document.acl_rules,
    freshness: document.freshness,
    migration: document.migration,
  }
  const errors = validateRuntimeConfigSnapshot(snapshot)
  if (errors.length) throw new Error(`runtime_config_legacy_source_invalid:${errors.join(',')}`)
  if (snapshot.migration.surfaces['codex-gateway.write'] !== 'legacy') {
    throw new Error('runtime_config_legacy_source_write_surface_not_legacy')
  }
  return { source_ref: sourceRef, source_path: sourcePath, snapshot }
}

export function legacyRuntimeCapabilityAllowed(
  source: RuntimeConfigLegacySource,
  requesterId: string,
  capability: string,
  target: string,
): boolean {
  try {
    return evaluateAcl(source.snapshot, bindDirectRequester(requesterId), capability, target).allowed
  } catch {
    return false
  }
}

export function codexWriteAclTarget(targetAgentId: string): string {
  // Routing recognizes several realtime peer identity forms. Map every one through the
  // same classifier before either runtime-config or legacy ACL evaluation so an alias
  // cannot evade the narrower realtime requester boundary in either migration mode.
  return isCodexRealtimeSessionPeer(targetAgentId)
    ? 'agent:codex-rt'
    : `agent:${targetAgentId}`
}

export function codexWriteAuthorizationInput(
  source: RuntimeConfigLegacySource,
  requesterId: string,
  targetAgentId: string,
): {
  requesterId: string
  capability: string
  target: string
  surface: string
  legacyAllowed: boolean
} {
  const target = codexWriteAclTarget(targetAgentId)
  return {
    requesterId,
    capability: 'codex.job.write',
    target,
    surface: 'codex-gateway.write',
    legacyAllowed: legacyRuntimeCapabilityAllowed(source, requesterId, 'codex.job.write', target),
  }
}

export function legacyCodexWriteRequesterAllowed(
  source: RuntimeConfigLegacySource,
  requesterId: string,
  targetAgentId: string,
): boolean {
  return codexWriteAuthorizationInput(source, requesterId, targetAgentId).legacyAllowed
}

export function legacyCodexWriteRequesterDenied(
  source: RuntimeConfigLegacySource,
  requesterIds: string[],
  targetAgentId: string,
): string[] {
  return requesterIds.filter((requesterId) => !legacyCodexWriteRequesterAllowed(source, requesterId, targetAgentId))
}
