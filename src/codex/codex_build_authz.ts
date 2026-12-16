import path from 'node:path'
import { createHash } from 'node:crypto'
import { realpathSync, statSync } from 'node:fs'

/** Minimal Redis surface used by codex build authorization. */
export interface BuildAuthzRedis {
  send(cmd: string, args: string[]): Promise<any>
}

/** Optional registration controls for a cwd allow-list entry. */
export interface RegisterCwdOpts {
  ttlS?: number
}

/** Target-bound selector controls. Selector leases are always finite. */
export interface RegisterTargetCwdSelectorOpts {
  ttlS?: number
  isDefault?: boolean
}

/** Inputs supplied by a codex.job requester for a workspace-write job. */
export interface AuthorizeWriteJobArgs {
  requesterId: string
  cwd: string
  threadKey?: string
}

/** Instance-local policy for the workspace-write authorization gate. */
export interface AuthorizeWriteJobConfig {
  allowWrite: boolean
  allowlist: string[]
  cwdRoots: string[]
}

/** Result of cwd canonicalization and root-prefix validation. */
export type CanonicalizeCwdFailureReason = 'cwd-not-absolute' | 'cwd-traversal' | 'cwd-missing' | 'cwd-not-dir' | 'cwd-outside-root' | 'cwd-symlink-escape'

export type CanonicalizeCwdResult =
  | { ok: true; realpath: string }
  | { ok: false; reason: CanonicalizeCwdFailureReason }

/** Result of the complete workspace-write authorization gate. */
export type AuthorizeWriteJobResult =
  | { ok: true; realpath: string }
  | { ok: false; reason: string }

/** Sanitized registration state used by admission/capacity checks. */
export type CwdRegistrationReadiness =
  | { ready: true; reason: 'ready' }
  | { ready: false; reason: 'cwd-not-registered' | 'cwd-registration-expired' | 'cwd-registration-unavailable' }

/** Canonical cwd plus its live registration state. */
export type CwdAdmissionReadiness =
  | { ready: true; reason: 'ready'; realpath: string }
  | { ready: false; reason: CanonicalizeCwdFailureReason }
  | { ready: false; reason: Exclude<CwdRegistrationReadiness, { ready: true }>['reason']; realpath: string }

export type TargetCwdDefaultState = 'none' | 'one' | 'multiple'

export type TargetCwdSelectorReadiness =
  | { ready: true; reason: 'ready'; defaultState: 'one'; cwdRef: string; realpath: string; generation: number }
  | { ready: false; reason: 'default-cwd-unavailable' | 'default-cwd-ambiguous' | 'cwd-registration-unavailable'; defaultState: TargetCwdDefaultState; generation: number }

export type TargetCwdRefResolution =
  | { ready: true; reason: 'ready'; cwdRef: string; realpath: string; generation: number }
  | { ready: false; reason: 'cwd-ref-invalid' | 'cwd-ref-unknown' | 'cwd-registration-unavailable'; generation: number }

/** Legacy default codex-build key prefix, used when no fleet namespace is configured. */
export const DEFAULT_CODEX_BUILD_KEY_PREFIX = 'alloyium:a2a:codex-build:'

/**
 * Resolve the fleet-namespaced Redis key prefix for codex-build coordination keys.
 *
 * Mirrors every other a2a key prefix (`A2A_PRESENCE_KEY_PREFIX`, `A2A_PUBKEY_KEY_PREFIX`,
 * …): the deployment sets `A2A_CODEX_BUILD_KEY_PREFIX` to the fleet namespace (e.g.
 * `alloyium:a2a:codex-build:`) and the launcher forwards the SAME value to every codex
 * worker. Because the launcher's `registerCwd` and the worker's `isCwdRegistered` both
 * derive their key from this one value, they can never split across namespaces (the bug
 * this replaces: a hardcoded `alloyium:` literal that ignored the fleet namespace).
 * Falls back to the legacy default so a fleet with no namespace env is unaffected.
 */
export function codexBuildKeyPrefix(env: Record<string, string | undefined> = process.env): string {
  const raw = (env.A2A_CODEX_BUILD_KEY_PREFIX ?? '').trim()
  return raw || DEFAULT_CODEX_BUILD_KEY_PREFIX
}

/** Redis set of canonical realpaths allowed for codex-build full-access jobs. */
export function cwdAllowSetKey(env?: Record<string, string | undefined>): string {
  return `${codexBuildKeyPrefix(env)}cwd-allow`
}

/** Redis sorted-set companion for per-entry cwd allow-list expiry timestamps. */
export function cwdAllowExpiryZsetKey(env?: Record<string, string | undefined>): string {
  return `${cwdAllowSetKey(env)}:expiry`
}

const AGENT_ID_RE = /^[a-z0-9-]{1,64}$/
const CWD_REF_RE = /^[a-z0-9][a-z0-9._-]{7,95}$/

export function isValidCwdRef(value: unknown): value is string {
  return typeof value === 'string' && CWD_REF_RE.test(value)
}

/** Stable, path-free selector for a target's sole default cwd across process restarts. */
export function defaultCwdRefForAgent(agentId: string): string | null {
  if (!AGENT_ID_RE.test(agentId)) return null
  const digest = createHash('sha256').update(`a2a-cwd-selector-v1\0${agentId}`).digest('hex').slice(0, 32)
  return `cwd-${digest}`
}

export function cwdSelectorHashKey(agentId: string, env?: Record<string, string | undefined>): string {
  return `${codexBuildKeyPrefix(env)}cwd-selector:${agentId}`
}

export function cwdSelectorExpiryKey(agentId: string, env?: Record<string, string | undefined>): string {
  return `${cwdSelectorHashKey(agentId, env)}:expiry`
}

export function cwdSelectorDefaultsKey(agentId: string, env?: Record<string, string | undefined>): string {
  return `${cwdSelectorHashKey(agentId, env)}:defaults`
}

export function cwdSelectorGenerationKey(agentId: string, env?: Record<string, string | undefined>): string {
  return `${cwdSelectorHashKey(agentId, env)}:generation`
}

/** Redis key binding a thread_key to its first workspace-write requester. */
export function threadOwnerKey(threadKey: string, env?: Record<string, string | undefined>): string {
  return `${codexBuildKeyPrefix(env)}thread-owner:${threadKey}`
}

/** TTL for thread_key ownership claims, in seconds. */
export const THREAD_OWNER_TTL_S = Math.max(1, Number(process.env.CODEX_BUILD_THREAD_OWNER_TTL_S ?? 24 * 3600) || 24 * 3600)

/** Redis operation timeout for authz checks; timeout is treated as deny. */
export const BUILD_AUTHZ_REDIS_TIMEOUT_MS = Math.max(1, Number(process.env.CODEX_BUILD_AUTHZ_REDIS_TIMEOUT_MS ?? 2500) || 2500)

function envCwdRoots(): string[] {
  return (process.env.CODEX_BUILD_CWD_ROOTS ?? '').split(',').map((s) => s.trim()).filter(Boolean)
}

function hasTraversalSegment(p: string): boolean {
  return p.split(/[\\/]+/).includes('..')
}

function isUnderRoot(realpath: string, root: string): boolean {
  const rel = path.relative(root, realpath)
  return rel === '' || (!!rel && !rel.startsWith('..') && !path.isAbsolute(rel))
}

function canonicalRoot(root: string): string | null {
  if (!path.isAbsolute(root) || hasTraversalSegment(root)) return null
  const normalized = path.normalize(root)
  if (hasTraversalSegment(normalized)) return null
  try {
    const real = path.normalize(realpathSync(normalized))
    return statSync(real).isDirectory() ? real : null
  } catch {
    return null
  }
}

function canonicalRootPair(root: string): { lexical: string; realpath: string } | null {
  if (!path.isAbsolute(root) || hasTraversalSegment(root)) return null
  const lexical = path.normalize(root)
  if (hasTraversalSegment(lexical)) return null
  const realpath = canonicalRoot(root)
  return realpath ? { lexical, realpath } : null
}

function normalizeRegisteredRealpath(realpath: string): string | null {
  if (typeof realpath !== 'string' || !path.isAbsolute(realpath) || hasTraversalSegment(realpath)) return null
  const normalized = path.normalize(realpath)
  return hasTraversalSegment(normalized) ? null : normalized
}

/**
 * Resolve and validate a cwd for workspace-write use.
 *
 * The input must be absolute, contain no `..` path segment, exist, be a directory,
 * and resolve via symlinks to a realpath under one configured allowed root.
 */
export function canonicalizeCwd(cwd: string, cwdRoots: string[] = envCwdRoots()): CanonicalizeCwdResult {
  if (typeof cwd !== 'string' || !path.isAbsolute(cwd)) return { ok: false, reason: 'cwd-not-absolute' }
  if (hasTraversalSegment(cwd)) return { ok: false, reason: 'cwd-traversal' }

  const normalized = path.normalize(cwd)
  if (hasTraversalSegment(normalized)) return { ok: false, reason: 'cwd-traversal' }

  let real: string
  try {
    real = path.normalize(realpathSync(normalized))
  } catch {
    return { ok: false, reason: 'cwd-missing' }
  }

  try {
    if (!statSync(real).isDirectory()) return { ok: false, reason: 'cwd-not-dir' }
  } catch {
    return { ok: false, reason: 'cwd-missing' }
  }

  const roots = cwdRoots.map(canonicalRootPair).filter((r): r is { lexical: string; realpath: string } => r !== null)
  if (!roots.some((root) => isUnderRoot(real, root.realpath))) {
    const enteredThroughAllowedRoot = roots.some((root) => isUnderRoot(normalized, root.lexical))
    return { ok: false, reason: enteredThroughAllowedRoot ? 'cwd-symlink-escape' : 'cwd-outside-root' }
  }

  return { ok: true, realpath: real }
}

function withTimeout<T>(p: Promise<T> | T, ms: number, label: string): Promise<T> {
  let t: ReturnType<typeof setTimeout> | undefined
  const timeout = new Promise<T>((_, reject) => {
    t = setTimeout(() => reject(new Error(`${label} timed out after ${ms}ms`)), ms)
  })
  return Promise.race([Promise.resolve(p), timeout]).finally(() => { if (t) clearTimeout(t) })
}

async function redisSend(redis: BuildAuthzRedis, cmd: string, args: string[]): Promise<any> {
  return withTimeout(redis.send(cmd, args), BUILD_AUTHZ_REDIS_TIMEOUT_MS, `redis.${cmd}`)
}

function redisBool(v: any): boolean {
  return v === true || v === 1 || v === '1' || v === 'OK'
}

// Every cwd registration has an expiry marker. "Permanent" registrations use the
// largest timestamp representable by JavaScript Date instead of omitting the marker;
// missing markers therefore always fail closed rather than becoming implicit grants.
const CWD_REGISTRATION_NO_EXPIRY_MS = 8_640_000_000_000_000

const CWD_REGISTER_SCRIPT = `
-- cwd-registration-register-v2
redis.call('ZADD', KEYS[2], ARGV[2], ARGV[1])
redis.call('SADD', KEYS[1], ARGV[1])
return 1
`

const CWD_UNREGISTER_SCRIPT = `
-- cwd-registration-unregister-v2
redis.call('ZADD', KEYS[2], ARGV[2], ARGV[1])
redis.call('SREM', KEYS[1], ARGV[1])
redis.call('ZREM', KEYS[2], ARGV[1])
return 1
`

const CWD_INSPECT_SCRIPT = `
-- cwd-registration-inspect-v2
local member = redis.call('SISMEMBER', KEYS[1], ARGV[1])
local score = redis.call('ZSCORE', KEYS[2], ARGV[1])
if member == 0 then
  if score then redis.call('ZREM', KEYS[2], ARGV[1]) end
  return 'missing'
end
if not score then
  redis.call('SREM', KEYS[1], ARGV[1])
  return 'missing'
end
local expires_at = tonumber(score)
local now_ms = tonumber(ARGV[2])
if not expires_at or not now_ms then return redis.error_reply('invalid cwd registration timestamp') end
if expires_at <= now_ms then
  redis.call('SREM', KEYS[1], ARGV[1])
  redis.call('ZREM', KEYS[2], ARGV[1])
  return 'expired'
end
return 'ready'
`

const CWD_SELECTOR_REGISTER_SCRIPT = `
-- cwd-selector-register-v1
local old_path = redis.call('HGET', KEYS[1], ARGV[1])
local old_default = redis.call('SISMEMBER', KEYS[3], ARGV[1])
redis.call('HSET', KEYS[1], ARGV[1], ARGV[2])
redis.call('ZADD', KEYS[2], ARGV[3], ARGV[1])
if ARGV[4] == '1' then redis.call('SADD', KEYS[3], ARGV[1]) else redis.call('SREM', KEYS[3], ARGV[1]) end
local new_default = ARGV[4] == '1' and 1 or 0
local generation = tonumber(redis.call('GET', KEYS[4]) or '0') or 0
if old_path ~= ARGV[2] or old_default ~= new_default then
  generation = generation + 1
  if generation > 2147483647 then generation = 1 end
  redis.call('SET', KEYS[4], tostring(generation))
end
return tostring(generation)
`

const CWD_SELECTOR_REVOKE_SCRIPT = `
-- cwd-selector-revoke-v1
local existed = redis.call('HDEL', KEYS[1], ARGV[1])
redis.call('ZREM', KEYS[2], ARGV[1])
local was_default = redis.call('SREM', KEYS[3], ARGV[1])
local generation = tonumber(redis.call('GET', KEYS[4]) or '0') or 0
if existed == 1 or was_default == 1 then
  generation = generation + 1
  if generation > 2147483647 then generation = 1 end
  redis.call('SET', KEYS[4], tostring(generation))
end
return tostring(generation)
`

const CWD_SELECTOR_DEFAULT_SCRIPT = `
-- cwd-selector-default-v1
local expired = redis.call('ZRANGEBYSCORE', KEYS[2], '-inf', ARGV[1])
local changed = false
for _, ref in ipairs(expired) do
  redis.call('HDEL', KEYS[1], ref)
  redis.call('ZREM', KEYS[2], ref)
  redis.call('SREM', KEYS[3], ref)
  changed = true
end
local defaults = redis.call('SMEMBERS', KEYS[3])
local live = {}
for _, ref in ipairs(defaults) do
  local path = redis.call('HGET', KEYS[1], ref)
  local expires_at = tonumber(redis.call('ZSCORE', KEYS[2], ref) or '0') or 0
  if path and expires_at > tonumber(ARGV[1]) then
    table.insert(live, {ref, path})
  else
    redis.call('HDEL', KEYS[1], ref)
    redis.call('ZREM', KEYS[2], ref)
    redis.call('SREM', KEYS[3], ref)
    changed = true
  end
end
local generation = tonumber(redis.call('GET', KEYS[4]) or '0') or 0
if changed then
  generation = generation + 1
  if generation > 2147483647 then generation = 1 end
  redis.call('SET', KEYS[4], tostring(generation))
end
if #live == 0 then return {'none', '', '', tostring(generation)} end
if #live > 1 then return {'multiple', '', '', tostring(generation)} end
return {'one', live[1][1], live[1][2], tostring(generation)}
`

const CWD_SELECTOR_RESOLVE_SCRIPT = `
-- cwd-selector-resolve-v1
local path = redis.call('HGET', KEYS[1], ARGV[1])
local expires_at = tonumber(redis.call('ZSCORE', KEYS[2], ARGV[1]) or '0') or 0
local generation = tonumber(redis.call('GET', KEYS[4]) or '0') or 0
if not path or expires_at <= tonumber(ARGV[2]) then
  local changed = redis.call('HDEL', KEYS[1], ARGV[1])
  redis.call('ZREM', KEYS[2], ARGV[1])
  local default_changed = redis.call('SREM', KEYS[3], ARGV[1])
  if changed == 1 or default_changed == 1 then
    generation = generation + 1
    if generation > 2147483647 then generation = 1 end
    redis.call('SET', KEYS[4], tostring(generation))
  end
  return {'missing', '', tostring(generation)}
end
return {'ready', path, tostring(generation)}
`

export const THREAD_OWNER_CLAIM_SCRIPT = `
-- thread-owner-claim-v1
local owner = redis.call('GET', KEYS[1])
if not owner then
  redis.call('SET', KEYS[1], ARGV[1], 'EX', ARGV[2])
  return 'claimed'
end
if owner == ARGV[1] then
  if redis.call('EXPIRE', KEYS[1], ARGV[2]) == 1 then return 'refreshed' end
  return redis.error_reply('thread owner disappeared during atomic refresh')
end
return 'conflict'
`

async function evalCwdRegistrationScript(
  redis: BuildAuthzRedis,
  script: string,
  realpath: string,
  ...argv: string[]
): Promise<any> {
  return redisSend(redis, 'EVAL', [
    script,
    '2',
    cwdAllowSetKey(),
    cwdAllowExpiryZsetKey(),
    realpath,
    ...argv,
  ])
}

function selectorKeys(agentId: string): string[] {
  return [
    cwdSelectorHashKey(agentId),
    cwdSelectorExpiryKey(agentId),
    cwdSelectorDefaultsKey(agentId),
    cwdSelectorGenerationKey(agentId),
  ]
}

async function evalCwdSelectorScript(redis: BuildAuthzRedis, script: string, agentId: string, ...argv: string[]): Promise<any> {
  return redisSend(redis, 'EVAL', [script, '4', ...selectorKeys(agentId), ...argv])
}

function selectorGeneration(value: unknown): number {
  const generation = Number(value)
  return Number.isInteger(generation) && generation >= 0 && generation <= 2_147_483_647 ? generation : 0
}

/** Register or renew one opaque cwd selector owned by exactly one target agent. */
export async function registerTargetCwdSelector(
  redis: BuildAuthzRedis,
  agentId: string,
  cwdRef: string,
  realpath: string,
  opts: RegisterTargetCwdSelectorOpts = {},
): Promise<{ ok: true; generation: number } | { ok: false; reason: 'cwd-ref-invalid' | 'cwd-registration-unavailable' }> {
  const rp = normalizeRegisteredRealpath(realpath)
  if (!AGENT_ID_RE.test(agentId) || !isValidCwdRef(cwdRef) || !rp) return { ok: false, reason: 'cwd-ref-invalid' }
  const ttlS = Number(opts.ttlS ?? 90)
  if (!Number.isFinite(ttlS) || ttlS <= 0 || ttlS > 86_400) return { ok: false, reason: 'cwd-ref-invalid' }
  try {
    const generation = await evalCwdSelectorScript(
      redis,
      CWD_SELECTOR_REGISTER_SCRIPT,
      agentId,
      cwdRef,
      rp,
      String(Date.now() + ttlS * 1000),
      opts.isDefault === false ? '0' : '1',
    )
    return { ok: true, generation: selectorGeneration(generation) }
  } catch {
    return { ok: false, reason: 'cwd-registration-unavailable' }
  }
}

export async function revokeTargetCwdSelector(redis: BuildAuthzRedis, agentId: string, cwdRef: string): Promise<boolean> {
  if (!AGENT_ID_RE.test(agentId) || !isValidCwdRef(cwdRef)) return false
  try {
    await evalCwdSelectorScript(redis, CWD_SELECTOR_REVOKE_SCRIPT, agentId, cwdRef)
    return true
  } catch {
    return false
  }
}

/** Resolve the only live default owned by a target. Zero and multiple defaults fail closed. */
export async function inspectTargetDefaultCwdSelector(redis: BuildAuthzRedis, agentId: string): Promise<TargetCwdSelectorReadiness> {
  if (!AGENT_ID_RE.test(agentId)) return { ready: false, reason: 'cwd-registration-unavailable', defaultState: 'none', generation: 0 }
  try {
    const raw = await evalCwdSelectorScript(redis, CWD_SELECTOR_DEFAULT_SCRIPT, agentId, String(Date.now()))
    if (!Array.isArray(raw) || raw.length < 4) throw new Error('bad selector response')
    const state = raw[0] === 'one' || raw[0] === 'multiple' ? raw[0] : 'none'
    const generation = selectorGeneration(raw[3])
    if (state === 'one' && isValidCwdRef(raw[1]) && normalizeRegisteredRealpath(String(raw[2] ?? ''))) {
      return { ready: true, reason: 'ready', defaultState: 'one', cwdRef: raw[1], realpath: String(raw[2]), generation }
    }
    if (state === 'multiple') return { ready: false, reason: 'default-cwd-ambiguous', defaultState: 'multiple', generation }
    return { ready: false, reason: 'default-cwd-unavailable', defaultState: 'none', generation }
  } catch {
    return { ready: false, reason: 'cwd-registration-unavailable', defaultState: 'none', generation: 0 }
  }
}

/** Resolve a caller-supplied selector only within the receiving target's namespace. */
export async function resolveTargetCwdRef(redis: BuildAuthzRedis, agentId: string, cwdRef: unknown): Promise<TargetCwdRefResolution> {
  if (!AGENT_ID_RE.test(agentId) || !isValidCwdRef(cwdRef)) return { ready: false, reason: 'cwd-ref-invalid', generation: 0 }
  try {
    const raw = await evalCwdSelectorScript(redis, CWD_SELECTOR_RESOLVE_SCRIPT, agentId, cwdRef, String(Date.now()))
    if (!Array.isArray(raw) || raw.length < 3) throw new Error('bad selector response')
    const generation = selectorGeneration(raw[2])
    const rp = normalizeRegisteredRealpath(String(raw[1] ?? ''))
    if (raw[0] === 'ready' && rp) return { ready: true, reason: 'ready', cwdRef, realpath: rp, generation }
    return { ready: false, reason: 'cwd-ref-unknown', generation }
  } catch {
    return { ready: false, reason: 'cwd-registration-unavailable', generation: 0 }
  }
}

/**
 * Register a canonical realpath as eligible for codex-build full-access jobs.
 *
 * Scheme: the cwd-allow set (`cwdAllowSetKey`) stores active realpaths and the
 * companion zset (`cwdAllowExpiryZsetKey`) stores an expiry marker for every member.
 * Registration updates both structures in one Redis script so an inspector cannot
 * observe or delete half of a renewal.
 */
export async function registerCwd(redis: BuildAuthzRedis, realpath: string, opts: RegisterCwdOpts = {}): Promise<boolean> {
  const rp = normalizeRegisteredRealpath(realpath)
  if (!rp) return false

  try {
    let expiresAtMs = CWD_REGISTRATION_NO_EXPIRY_MS
    if (opts.ttlS !== undefined) {
      const ttlS = Number(opts.ttlS)
      if (!Number.isFinite(ttlS)) return false
      expiresAtMs = Date.now() + Math.max(0, ttlS) * 1000
    }
    return redisBool(await evalCwdRegistrationScript(redis, CWD_REGISTER_SCRIPT, rp, String(expiresAtMs)))
  } catch {
    return false
  }
}

/**
 * Unregister a canonical realpath from codex-build workspace-write eligibility.
 *
 * A temporary expired tombstone is written before removal inside one Redis script.
 * If a later command errors, the tombstone remains fail-closed; it can never be
 * removed while stale membership survives.
 */
export async function unregisterCwd(redis: BuildAuthzRedis, realpath: string): Promise<boolean> {
  const rp = normalizeRegisteredRealpath(realpath)
  if (!rp) return false

  try {
    return redisBool(await evalCwdRegistrationScript(redis, CWD_UNREGISTER_SCRIPT, rp, String(Date.now() - 1)))
  } catch {
    return false
  }
}

/**
 * Return whether a canonical realpath is currently registered and unexpired.
 *
 * Redis errors are fail-closed and return false.
 */
export async function inspectCwdRegistration(redis: BuildAuthzRedis, realpath: string): Promise<CwdRegistrationReadiness> {
  const rp = normalizeRegisteredRealpath(realpath)
  if (!rp) return { ready: false, reason: 'cwd-not-registered' }

  try {
    const state = String(await evalCwdRegistrationScript(redis, CWD_INSPECT_SCRIPT, rp, String(Date.now())))
    if (state === 'ready') return { ready: true, reason: 'ready' }
    if (state === 'expired') return { ready: false, reason: 'cwd-registration-expired' }
    if (state === 'missing') return { ready: false, reason: 'cwd-not-registered' }
    return { ready: false, reason: 'cwd-registration-unavailable' }
  } catch {
    return { ready: false, reason: 'cwd-registration-unavailable' }
  }
}

export async function isCwdRegistered(redis: BuildAuthzRedis, realpath: string): Promise<boolean> {
  return (await inspectCwdRegistration(redis, realpath)).ready
}

/**
 * Evaluate exactly the cwd prerequisites shared by omitted-cwd dispatch and
 * fleet capacity. This deliberately excludes requester/thread checks: those
 * remain per-job in authorizeWriteJob and are never weakened by readiness.
 */
export async function inspectCwdAdmission(
  redis: BuildAuthzRedis,
  cwd: string,
  cwdRoots: string[] = envCwdRoots(),
): Promise<CwdAdmissionReadiness> {
  const canonical = canonicalizeCwd(cwd, cwdRoots)
  if (!canonical.ok) return { ready: false, reason: canonical.reason }
  const registration = await inspectCwdRegistration(redis, canonical.realpath)
  if (!registration.ready) return { ...registration, realpath: canonical.realpath }
  return { ready: true, reason: 'ready', realpath: canonical.realpath }
}

async function claimThreadKey(redis: BuildAuthzRedis, threadKey: string, requesterId: string): Promise<{ ok: true } | { ok: false; reason: string }> {
  const state = String(await redisSend(redis, 'EVAL', [
    THREAD_OWNER_CLAIM_SCRIPT,
    '1',
    threadOwnerKey(threadKey),
    requesterId,
    String(THREAD_OWNER_TTL_S),
  ]))
  if (state === 'claimed' || state === 'refreshed') return { ok: true }
  if (state === 'conflict') return { ok: false, reason: 'thread-key-conflict' }
  return { ok: false, reason: 'redis-error' }
}

/**
 * Pure workspace-write authorization gate for codex-build jobs.
 *
 * Check order is fail-closed: instance write flag, requester allowlist, cwd
 * canonicalization/root check, dev-pm cwd registry, required thread_key, then
 * thread_key ownership. The gateway rejects missing thread_key earlier, but this
 * module also denies it in depth.
 */
export async function authorizeWriteJob(redis: BuildAuthzRedis, args: AuthorizeWriteJobArgs, cfg: AuthorizeWriteJobConfig): Promise<AuthorizeWriteJobResult> {
  try {
    if (!cfg.allowWrite) return { ok: false, reason: 'write-disabled' }
    if (!(cfg.allowlist ?? []).includes(args.requesterId)) return { ok: false, reason: 'requester-not-allowlisted' }

    const cwd = canonicalizeCwd(args.cwd, cfg.cwdRoots ?? [])
    if (!cwd.ok) return cwd

    const registration = await inspectCwdRegistration(redis, cwd.realpath)
    if (!registration.ready) return { ok: false, reason: registration.reason }

    const threadKey = typeof args.threadKey === 'string' ? args.threadKey.trim() : ''
    if (!threadKey) return { ok: false, reason: 'thread-key-required' }

    const claimed = await claimThreadKey(redis, threadKey, args.requesterId)
    if (!claimed.ok) return claimed

    return { ok: true, realpath: cwd.realpath }
  } catch {
    return { ok: false, reason: 'authz-error' }
  }
}
