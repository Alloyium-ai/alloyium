import { randomUUID } from 'node:crypto'
import { isCredentialMaterial } from '../../src/runtime/runtime_config_import_credentials.ts'

/**
 * Attempt bound for one probe value. It is the bound of the diagnostics test in
 * runtime_config_postgres.test.ts. A random 12-hex suffix trips the credential heuristic in
 * about 2.2% of samples (ticket 12713), so 32 refused samples in a row are not a practical case.
 */
export const MIGRATION_PROBE_ATTEMPTS = 32

const randomSuffix = (): string => randomUUID().replaceAll('-', '').slice(0, 12)

/** Return `<prefix>_probe_<suffix>` that the credential heuristic accepts, with a bounded retry. */
export function migrationProbeValue(prefix: string, suffix: () => string = randomSuffix): string {
  let value = `${prefix}_probe_${suffix()}`
  for (let attempt = 1; attempt < MIGRATION_PROBE_ATTEMPTS && isCredentialMaterial(value); attempt++) {
    value = `${prefix}_probe_${suffix()}`
  }
  return value
}
