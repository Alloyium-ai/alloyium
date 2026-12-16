// Request-time policy configuration. The projection provider owns durable last-good recovery.
import { bindDirectRequester, isSubjectPattern, subjectPatternMatches, type RuntimeConfigResolver } from '../runtime/runtime_config_plane.ts'
import type { AccessPolicy } from './access_token_issuer.ts'
import { CUSTODY_UNAVAILABLE, failedCustody, parseCustodyContracts, statIdentity, type CustodyState } from './access_custody.ts'
import { readFileSync } from 'node:fs'

export const ROLE_SCOPES_SURFACE = 'access-policy.role-scopes'
export const CUSTODY_SURFACE = 'access-policy.custody'
export const CUSTODY_KEY = 'access-policy.custody.contracts'
export const LAUNCHER_POLICY_KEY = 'access-policy.launcher'
export const ROLE_SCOPES_KEY = 'access-policy.roles'
export const STANDING_SURFACE = 'launcher.standing'
export const STANDING_KEY = 'launcher.standing_agent_ids'

export async function runtimeRolePolicy<T extends { roles?: AccessPolicy['roles']; launcher?: AccessPolicy['launcher'] }>(
  resolver: RuntimeConfigResolver | null | undefined, agentId: string, legacy: T,
): Promise<T> {
  if (!resolver) return legacy
  let result, launcher
  try {
    resolver = await resolver.pin()
    launcher = await resolver.config({ requester: bindDirectRequester(agentId), key: LAUNCHER_POLICY_KEY,
      surface: ROLE_SCOPES_SURFACE, legacy: () => ({ found: true, value: legacy.launcher }) })
    result = await resolver.config({ requester: bindDirectRequester(agentId), key: ROLE_SCOPES_KEY,
    surface: ROLE_SCOPES_SURFACE, legacy: () => ({ found: true, value: legacy.roles ?? {} }) }) }
  catch { return { ...legacy, roles: {}, launcher: undefined } }
  const roles = result.found ? checkedRoles(result.value) : null
  const value = launcher.found ? launcher.value as AccessPolicy['launcher'] : undefined
  const valid = value && typeof value === 'object' && !Array.isArray(value)
    && typeof value.enabled === 'boolean' && Array.isArray(value.allowed_creators)
    && value.allowed_creators.every(id => typeof id === 'string' && isSubjectPattern(id))
    && Array.isArray(value.allowed_scopes) && value.allowed_scopes.every(scope => typeof scope === 'string')
  return { ...legacy, roles: roles ?? {}, launcher: valid ? value : undefined }
}

function checkedRoles(value: unknown): AccessPolicy['roles'] | null {
  if (!value || typeof value !== 'object' || Array.isArray(value)) return null
  for (const [name, entry] of Object.entries(value)) {
    if (!/^[A-Za-z0-9_.-]{1,64}$/.test(name) || !entry || typeof entry !== 'object') return null
    const scopes = Array.isArray(entry) ? entry : entry.scopes
    if (!Array.isArray(scopes) || scopes.some(scope => typeof scope !== 'string')) return null
    if (!Array.isArray(entry) && entry.max_ttl_sec !== undefined &&
      (!Number.isSafeInteger(entry.max_ttl_sec) || entry.max_ttl_sec < 1)) return null
  }
  return value as AccessPolicy['roles']
}

/**
 * The custody contracts for one request (review #831 SA-4), resolved like the role bundles above.
 * Mode `legacy`/`shadow` = the release contract files (`legacy()`), `store` = the plane row
 * `access-policy.custody.contracts` (a list of contract documents), `intersection` = the row only
 * when it equals the files. An absent surface, an unreadable projection, a resolver fault or an
 * invalid value gives a failed state: the evaluator then denies every repository scope.
 */
export async function runtimeCustody(resolver: RuntimeConfigResolver | null | undefined, agentId: string,
  legacy: () => CustodyState): Promise<CustodyState> {
  if (!resolver) return legacy()
  let legacyState: CustodyState | undefined
  const legacyValue = () => {
    legacyState = legacy()
    return legacyState.ok ? { found: true, value: legacyState.contracts } : { found: false }
  }
  let result
  try {
    result = await resolver.config({ requester: bindDirectRequester(agentId), key: CUSTODY_KEY, surface: CUSTODY_SURFACE, legacy: legacyValue })
  } catch (error) { return failedCustody(error) }
  if (!result.found) {
    // A failed legacy read keeps its own named error; any other miss is an unavailable source.
    const legacyMode = result.migration_mode === 'legacy' || result.migration_mode === 'shadow' || result.migration_mode === 'legacy-fallback'
    return legacyMode && legacyState && !legacyState.ok ? legacyState : failedCustody(CUSTODY_UNAVAILABLE)
  }
  try { return { ok: true, contracts: parseCustodyContracts(result.value) } }
  catch (error) { return failedCustody(error) }
}

export async function runtimeStandingPatterns(resolver: RuntimeConfigResolver | null, agentId: string,
  legacy: ReadonlySet<string>): Promise<Set<string> | null> {
  if (!resolver) return new Set(legacy)
  const result = await resolver.config({ requester: bindDirectRequester(agentId), key: STANDING_KEY,
    surface: STANDING_SURFACE, legacy: () => ({ found: true, value: [...legacy] }) })
  if (!result.found || !Array.isArray(result.value) || result.value.some(pattern =>
    typeof pattern !== 'string' || !isSubjectPattern(pattern) || /-sub-|-sub$|^sub-/.test(pattern))) return null
  return new Set(result.value)
}

export function standingPatternMatches(agentId: string, patterns: ReadonlySet<string>): boolean {
  if (!/^[a-z0-9][a-z0-9-]{0,63}$/.test(agentId) || /-sub-|-sub$|^sub-/.test(agentId)) return false
  return [...patterns].some(pattern => subjectPatternMatches(agentId, pattern))
}

export type PolicyFileSourceOpts<T> = { empty: T; stat?: (file: string) => string | null; log?: (line: string) => void }

/**
 * the access-policy file, read again when its identity (device, inode, size, mtime,
 * ctime) changes, so a grant applies at the next decision without a session or service restart.
 * `read()` costs one stat while nothing changed. An invalid or unreadable file keeps the last
 * valid policy (`empty` before the first valid read) and logs one line per new identity.
 */
export class PolicyFileSource<T extends object> {
  private cached: { id: string | null; policy: T } | null = null
  private failedId: string | null | undefined

  constructor(private readonly file: string, private readonly opts: PolicyFileSourceOpts<T>) {}

  read(): T {
    const id = (this.opts.stat ?? statIdentity)(this.file)
    if (this.cached && id !== null && id === this.cached.id) return this.cached.policy
    if (id !== null && id === this.failedId) return this.cached?.policy ?? this.opts.empty
    try {
      const parsed: unknown = JSON.parse(readFileSync(this.file, 'utf8'))
      if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) throw new Error('not a JSON object')
      this.cached = { id, policy: parsed as T }
      this.failedId = undefined
      return this.cached.policy
    } catch (err) {
      if (id !== this.failedId) {
        const kept = this.cached ? 'last valid policy kept' : 'deny-all policy used'
        ;(this.opts.log ?? ((line: string) => console.error(line)))(`access policy file ${this.file} unusable (${(err as Error).message}); ${kept}`)
      }
      this.failedId = id
      return this.cached?.policy ?? this.opts.empty
    }
  }
}
