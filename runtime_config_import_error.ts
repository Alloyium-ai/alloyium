import { isCredentialMaterial, runtimeConfigErrorCode } from './runtime_config_import_credentials.ts'

/** A typed import failure whose details never include source contents. */
export class RuntimeConfigImportError extends Error {
  readonly details: string[]
  readonly code: string

  constructor(code: string, details: string[] = []) {
    const generatedCode = runtimeConfigErrorCode(code) ?? 'runtime_config_failed'
    const safe = [...(generatedCode === code ? [] : [code]), ...details].slice(0, 32).map(detail => isCredentialMaterial(detail) ? '[redacted]' : detail)
    super(safe.length ? `${generatedCode}:${safe.join(',')}` : generatedCode)
    this.code = generatedCode
    this.details = safe
    this.name = 'RuntimeConfigImportError'
  }
}
