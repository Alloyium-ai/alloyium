import { constants, openSync, fstatSync, readSync, closeSync } from 'node:fs'
import { isAbsolute } from 'node:path'

export type VaultRole = { role: string; scopes: string[] }
type RoleToken = { token_file: string; token_name: string }
export type VaultReadConfig = {
  vault_url: string
  role_tokens: Record<string, RoleToken>
  timeout_ms?: number
  max_response_bytes?: number
  max_token_bytes?: number
}

export class VaultReadError extends Error {
  constructor(readonly code: string) { super(code) }
}
const fail = (code: string): never => { throw new VaultReadError(code) }
const obj = (v: unknown): v is Record<string, any> => !!v && typeof v === 'object' && !Array.isArray(v)
const keys = (v: Record<string, any>, allowed: string[]) => Object.keys(v).every(k => allowed.includes(k))

// Logical paths have one spelling. In particular, the HTTP 'secrets' prefix is not an alias.
export function validVaultReadPath(v: unknown): v is string {
  return typeof v === 'string' && v.length <= 400 && /^[a-z0-9][-a-z0-9_]*(\/[a-z0-9][-a-z0-9_]*)*$/.test(v)
    && !v.startsWith('secrets/') && v !== 'secrets'
}
export function validVaultField(v: unknown): v is string {
  return typeof v === 'string' && /^[a-zA-Z0-9_-]{1,128}$/.test(v)
}
function limit(value: unknown, fallback: number, maximum: number): number {
  if (value === undefined) return fallback
  if (!Number.isSafeInteger(value) || Number(value) < 1 || Number(value) > maximum) return fail('vault_config_invalid')
  return Number(value)
}

// O_NOFOLLOW and fstat bind permission, owner, type and size checks to the opened inode.
// Read at most limit+1 bytes even if a writer grows the file after fstat.
export function readPrivateVaultFile(path: string, maximum: number): string {
  let fd: number | undefined
  try {
    if (!isAbsolute(path)) return fail('vault_config_invalid')
    fd = openSync(path, constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK)
    const stat = fstatSync(fd)
    if (!stat.isFile() || (stat.mode & 0o777) !== 0o600 || stat.uid !== process.geteuid?.() || stat.size > maximum) {
      return fail('vault_config_invalid')
    }
    const buf = Buffer.alloc(maximum + 1)
    let used = 0
    while (used < buf.length) {
      const count = readSync(fd, buf, used, buf.length - used, null)
      if (!count) break
      used += count
    }
    if (!used || used > maximum) return fail('vault_config_invalid')
    return buf.subarray(0, used).toString('utf8')
  } catch { return fail('vault_config_invalid') }
  finally { if (fd !== undefined) closeSync(fd) }
}

export function loadVaultReadConfig(path = process.env.A2A_VAULT_READ_CONFIG_FILE): VaultReadConfig | null {
  if (!path) return null
  try {
    const maximum = limit(process.env.A2A_VAULT_READ_MAX_CONFIG_BYTES === undefined ? undefined : Number(process.env.A2A_VAULT_READ_MAX_CONFIG_BYTES), 65536, 1048576)
    return validateVaultReadConfig(JSON.parse(readPrivateVaultFile(path, maximum)))
  } catch { return fail('vault_config_invalid') }
}
export function validateVaultReadConfig(raw: unknown): VaultReadConfig {
  if (!obj(raw) || !keys(raw, ['vault_url', 'role_tokens', 'timeout_ms', 'max_response_bytes', 'max_token_bytes']) || !obj(raw.role_tokens)) return fail('vault_config_invalid')
  let url: URL
  try { url = new URL(raw.vault_url) } catch { return fail('vault_config_invalid') }
  if (!['https:', 'http:'].includes(url.protocol) || url.username || url.password || url.search || url.hash || url.pathname !== '/') return fail('vault_config_invalid')
  const files = new Set<string>(), names = new Set<string>()
  const roles: Record<string, RoleToken> = Object.create(null)
  for (const [role, entry] of Object.entries(raw.role_tokens)) {
    if (!/^[a-z0-9-]{1,64}$/.test(role) || !obj(entry) || !keys(entry, ['token_file', 'token_name'])
      || typeof entry.token_file !== 'string' || !isAbsolute(entry.token_file)
      || typeof entry.token_name !== 'string' || !/^[a-z0-9][-a-z0-9_]{0,127}$/.test(entry.token_name)
      || /^(bootstrap[-_]?master|kai[-_]main)$/.test(entry.token_name)
      || files.has(entry.token_file) || names.has(entry.token_name)) return fail('vault_config_invalid')
    files.add(entry.token_file); names.add(entry.token_name)
    roles[role] = { token_file: entry.token_file, token_name: entry.token_name }
  }
  return {
    vault_url: url.origin, role_tokens: roles,
    timeout_ms: limit(raw.timeout_ms, 10000, 2147483647),
    max_response_bytes: limit(raw.max_response_bytes, 65536, 10485760),
    max_token_bytes: limit(raw.max_token_bytes, 4096, 1048576),
  }
}

// A Vault prefix grants its own entry and every descendant. Both must fit role
// policy. An exact-only entry grant cannot contain prefix authority.
export function vaultTokenScopeAllowed(prefix: unknown, grants: string[]): boolean {
  if (!validVaultReadPath(prefix)) return false
  const paths = grants.flatMap(grant => {
    const match = /^vault:path:([^:]+):read$/.exec(grant)
    if (!match) return []
    const subtree = match[1].endsWith('/*')
    const base = subtree ? match[1].slice(0, -2) : match[1]
    return validVaultReadPath(base) ? [{ base, subtree }] : []
  })
  const self = paths.some(p => prefix === p.base && !p.subtree || p.subtree && prefix.startsWith(p.base + '/'))
  const descendants = paths.some(p => p.subtree && (prefix === p.base || prefix.startsWith(p.base + '/')))
  return self && descendants
}
function finiteReader(raw: unknown, name: string, role: VaultRole, path: string, now: number): number {
  if (!obj(raw) || raw.name !== name || raw.admin !== false || raw.write !== false || raw.is_bootstrap !== false
    || typeof raw.expires_at !== 'string' || !/T.*(?:Z|[+-]\d\d:\d\d)$/.test(raw.expires_at)
    || !Array.isArray(raw.scopes) || !raw.scopes.length || !raw.scopes.every(s => vaultTokenScopeAllowed(s, role.scopes))
    || !raw.scopes.some(s => path === s || path.startsWith(s + '/'))) return fail('vault_token_invalid')
  const expiry = Date.parse(raw.expires_at)
  if (!Number.isFinite(expiry) || expiry <= now) return fail('vault_token_invalid')
  return expiry
}

export class VaultReadClient {
  constructor(
    private readonly config: VaultReadConfig,
    private readonly fetchImpl: typeof fetch = fetch,
    private readonly now: () => number = Date.now,
  ) {}

  async read(role: VaultRole, path: string, field: string | undefined, leaseExpiry: number): Promise<{ value: unknown; expiresAt: number }> {
    if (!validVaultReadPath(path) || (field !== undefined && !validVaultField(field))) return fail('bad_request')
    // The supported Vault router handles this suffix as a field read before its
    // catch-all entry route. Refuse the ambiguous whole-entry URL.
    if (field === undefined && /\/field\/[^/]+$/.test(path)) return fail('bad_request')
    const config = validateVaultReadConfig(this.config)
    const entry = Object.hasOwn(config.role_tokens, role.role) ? config.role_tokens[role.role] : undefined
    if (!entry) return fail('vault_role_unconfigured')
    const token = readPrivateVaultFile(entry.token_file, config.max_token_bytes!).trim()
    if (!token || /[\s\x00-\x1f\x7f]/.test(token)) return fail('vault_token_invalid')
    const metadata = await this.get('/v1/tokens/self', token, leaseExpiry, false, config)
    const tokenExpiry = finiteReader(metadata, entry.token_name, role, path, this.now())
    const deadline = Math.min(leaseExpiry, tokenExpiry)
    if (deadline <= this.now()) return fail('vault_lease_invalid')
    const suffix = field === undefined ? '' : `/field/${encodeURIComponent(field)}`
    const value = await this.get(`/v1/secrets/${path.split('/').map(encodeURIComponent).join('/')}${suffix}`, token, deadline, field !== undefined, config)
    if (deadline <= this.now()) return fail('vault_lease_invalid')
    if (field === undefined && !obj(value)) return fail('vault_response_invalid')
    return { value, expiresAt: deadline }
  }

  private async get(path: string, token: string, deadline: number, text: boolean, config: VaultReadConfig): Promise<unknown> {
    const remaining = Math.min(config.timeout_ms!, deadline - this.now())
    if (remaining <= 0) return fail('vault_lease_invalid')
    const controller = new AbortController()
    let timer: ReturnType<typeof setTimeout> | undefined
    const timeout = new Promise<never>((_, reject) => {
      timer = setTimeout(() => { controller.abort(); reject(new VaultReadError('vault_timeout')) }, remaining)
    })
    try {
      return await Promise.race([this.request(path, token, controller.signal, text, config), timeout])
    } catch (e) {
      if (e instanceof VaultReadError) throw e
      return fail('vault_unavailable')
    } finally { clearTimeout(timer); controller.abort() }
  }

  private async request(path: string, token: string, signal: AbortSignal, text: boolean, config: VaultReadConfig): Promise<unknown> {
    const response = await this.fetchImpl(config.vault_url + path, {
      method: 'GET', headers: { Authorization: `Bearer ${token}` }, redirect: 'manual', signal,
    })
    if (response.status !== 200) {
      void response.body?.cancel().catch(() => {})
      if (response.status >= 300 && response.status < 400) return fail('vault_redirect_denied')
      return fail(response.status === 401 ? 'vault_unauthorized' : response.status === 403 ? 'vault_forbidden' : response.status === 404 ? 'vault_not_found' : 'vault_http_error')
    }
    const maximum = config.max_response_bytes!
    const length = response.headers.get('content-length')
    if (length !== null && (!/^\d+$/.test(length) || Number(length) > maximum)) {
      void response.body?.cancel().catch(() => {})
      return fail('vault_response_too_large')
    }
    const reader = response.body?.getReader()
    if (!reader) return fail('vault_response_invalid')
    const chunks: Uint8Array[] = []
    let used = 0
    try {
      for (;;) {
        const chunk = await reader.read()
        if (chunk.done) break
        used += chunk.value.length
        if (used > maximum) return fail('vault_response_too_large')
        chunks.push(chunk.value)
      }
    } finally { void reader.cancel().catch(() => {}) }
    const body = Buffer.concat(chunks, used).toString('utf8')
    if (text) return body
    try { return JSON.parse(body) } catch { return fail('vault_response_invalid') }
  }
}
