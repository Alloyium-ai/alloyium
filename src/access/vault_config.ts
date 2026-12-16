import { bindDirectRequester, type RuntimeConfigResolver } from '../runtime/runtime_config_plane.ts'

// These keys and placeholders are the runtime document protocol, not fleet values.
export const VAULT_GUIDANCE_CONFIG_KEY = 'vault.guidance-policy'
export const VAULT_MATERIALIZATION_CONFIG_KEY = 'vault.materialization'
export const VAULT_LABELS = ['kai', 'taskboard', 'forgejo', 'github'] as const
export type VaultLabel = typeof VAULT_LABELS[number]

export type VaultGuidancePolicy = { literals: readonly string[]; domainSuffixes: readonly string[] }
export type VaultMaterializationPolicy = { url: string; paths: Record<VaultLabel, string> }

/** Read a fresh, audited store value. No legacy fallback is permitted for Vault policy. */
export async function readVaultConfig(resolver: RuntimeConfigResolver | null | undefined, subject: string | undefined, key: string): Promise<unknown> {
  if (!resolver || !subject) throw new Error('vault_config_unavailable')
  const resolution = await resolver.config({ requester: bindDirectRequester(subject), key })
  if (!resolution.found || resolution.stale || resolution.fallback || resolution.migration_mode !== 'store') {
    throw new Error('vault_config_unavailable')
  }
  return resolution.value
}

function record(value: unknown): Record<string, unknown> {
  if (!value || typeof value !== 'object' || Array.isArray(value)) throw new Error('vault_config_invalid')
  return value as Record<string, unknown>
}

function text(value: unknown): string {
  if (typeof value !== 'string' || !value.length || value !== value.trim() || /[\p{Cc}\p{Cf}\p{Cs}]/u.test(value)) {
    throw new Error('vault_config_invalid')
  }
  return value
}

/** Validate the whole denylist before it can guard a response. Errors never echo values. */
export function parseVaultGuidancePolicy(value: unknown): VaultGuidancePolicy {
  const raw = record(value)
  const list = (value: unknown): string[] => {
    if (!Array.isArray(value) || !value.length) throw new Error('vault_config_invalid')
    const values = value.map(item => text(item).toLowerCase())
    if (new Set(values).size !== values.length) throw new Error('vault_config_invalid')
    return values
  }
  const literals = list(raw.literals)
  const domainSuffixes = list(raw.domainSuffixes)
  // DNS label lengths are protocol invariants (RFC 1035), not tunable limits.
  if (domainSuffixes.some(domain => domain.length > 253 || !domain.includes('.') || domain.split('.').some(label => !/^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$/.test(label)))) {
    throw new Error('vault_config_invalid')
  }
  return { literals: Object.freeze(literals), domainSuffixes: Object.freeze(domainSuffixes) }
}

/** Only relative path segments and one whole-segment role placeholder are accepted. */
export function validateVaultPathTemplate(value: unknown, roleScoped: boolean): string {
  const template = text(value)
  const segments = template.split('/')
  if (segments.some(segment => segment !== '{role}' && !/^[A-Za-z0-9_-]+$/.test(segment))
    || segments.filter(segment => segment === '{role}').length !== (roleScoped ? 1 : 0)) {
    throw new Error('vault_config_invalid_template')
  }
  return template
}

/** Accept only an HTTP(S) origin, canonicalizing an optional slash and default port. */
export function validateVaultOrigin(value: unknown): string {
  let url: URL
  try {
    const input = text(value)
    // Check the original spelling too: HTTP(S) URL parsing treats backslashes
    // as path separators and erases dot paths and empty query/fragment delimiters.
    if (!/^https?:\/\/[^\\/?#]+\/?$/i.test(input)) throw new Error('invalid origin')
    url = new URL(input)
  } catch { throw new Error('vault_config_invalid_url') }
  if (!['https:', 'http:'].includes(url.protocol) || url.username || url.password || url.pathname !== '/' || url.search || url.hash) {
    throw new Error('vault_config_invalid_url')
  }
  return url.origin
}

/** Validate routing before credentials are loaded, and again before they are transmitted. */
export function parseVaultMaterializationPolicy(value: unknown): VaultMaterializationPolicy {
  const raw = record(value)
  const url = validateVaultOrigin(raw.url)
  const rawPaths = record(raw.paths)
  const paths = Object.fromEntries(VAULT_LABELS.map(label => [label, validateVaultPathTemplate(rawPaths[label], label !== 'kai')])) as Record<VaultLabel, string>
  return { url, paths }
}
