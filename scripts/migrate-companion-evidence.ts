#!/usr/bin/env bun
import { checkLegacyImportDocument } from '../src/runtime/runtime_config_import.ts'
import { readImportJson } from '../src/runtime/runtime_config_import_io.ts'
import { clientProjectionSchema } from '../src/companion/companion_runtime_config.ts'
import { validateNonSecretValue } from '../src/runtime/runtime_config_plane.ts'
import { lifecycleEvidence } from '../src/companion/companion_evidence_config.ts'

/** Prepare reviewed revision content for the existing config set command and signed projector. No live writes. */
export function migrateEvidence(document: any, seed: unknown) {
  const evidence = lifecycleEvidence(seed)
  if (!Array.isArray(document?.config)) throw new Error('companion_evidence_revision_required')
  const migrated = structuredClone(document)
  let count = 0
  for (const entry of migrated.config) {
    if (entry.key !== 'mcp.tunnel.client') continue
    if (!entry.value?.lifecycle || typeof entry.value.lifecycle !== 'object' || Array.isArray(entry.value.lifecycle)) {
      throw new Error('companion_evidence_lifecycle_required')
    }
    // Existing explicit values stay. A malformed explicit value refuses the migration.
    if (!Object.hasOwn(entry.value.lifecycle, 'evidence')) entry.value.lifecycle.evidence = evidence
    lifecycleEvidence(entry.value.lifecycle.evidence)
    clientProjectionSchema.parse(entry.value)
    if (validateNonSecretValue(entry.value, 'client', [], undefined, '$', 'other', entry.key).length) {
      throw new Error('companion_evidence_projection_invalid')
    }
    count++
  }
  if (!count) throw new Error('companion_evidence_client_required')
  // Validate revision structure and every entry's metadata through the existing import boundary.
  // Client values use their strict projection schema and the config-set classifier above.
  checkLegacyImportDocument({ ...migrated, config: migrated.config.map((entry: any) => entry.key === 'mcp.tunnel.client'
    ? { ...entry, value: { lifecycle: { evidence: entry.value.lifecycle.evidence } } } : entry) })
  return migrated
}

if (import.meta.main) {
  try {
    const [document, seed, ...extra] = process.argv.slice(2)
    if (!document || !seed || extra.length) throw new Error('companion_evidence_migration_arguments')
    const result = migrateEvidence(readImportJson(document), readImportJson(seed))
    process.stdout.write(`${JSON.stringify(result, null, 2)}\n`)
  } catch {
    // Import diagnostics can contain source data. The offline command returns one fixed code.
    process.stderr.write('companion_evidence_migration_failed\n')
    process.exitCode = 1
  }
}
