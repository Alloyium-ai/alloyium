import { execFileSync } from 'node:child_process'
import { realpathSync } from 'node:fs'
import { createHash, randomUUID } from 'node:crypto'
import { workerCwdLeaseTtlSchema } from './worker_runtime_config.ts'
import { incarnationEnded, parseProcessIncarnation, type ProcessIncarnation } from '../runtime/process_incarnation.ts'

/** Subdirectories and symlinks share the enclosing checkout's lease. */
export function workerWorkingTree(cwd: string): string {
  const path = realpathSync(cwd)
  try {
    return realpathSync(execFileSync('git', ['-C', path, 'rev-parse', '--show-toplevel'],
      { encoding: 'utf8', stdio: ['ignore', 'pipe', 'ignore'] }).trim())
  } catch { return path }
}

/** A synchronous lease closes the gap between admission and background execution. */
export class WorkerCwdLeases {
  private jobs = new Map<string, { tree: string; write: boolean }>()
  constructor(private identifyTree = workerWorkingTree) {}

  acquire(jobId: string, cwd: string, write: boolean): { ok: true } | { ok: false; reason: string } {
    if (this.jobs.has(jobId)) return { ok: false, reason: 'cwd-lease-already-held' }
    let tree: string
    try { tree = this.identifyTree(cwd) }
    catch { return { ok: false, reason: 'cwd-lease-unavailable' } }
    for (const lease of this.jobs.values()) {
      if (lease.tree === tree && (write || lease.write)) return { ok: false, reason: 'cwd-lease-conflict' }
    }
    this.jobs.set(jobId, { tree, write })
    return { ok: true }
  }

  release(jobId: string): void { this.jobs.delete(jobId) }
}

// This protocol key is shared across lifecycle namespace changes on the same Redis bus.
export const WORKER_CWD_LEASE_SCHEMA = 'alloyium.worker.cwd-lease.v1'

/** The owner lease key; its persistent active guard is this key plus `:active`. */
export function workerCwdLeaseKey(tree: string): string {
  return `${WORKER_CWD_LEASE_SCHEMA}:${createHash('sha256').update(tree).digest('hex')}`
}

export type WorkerCwdLeaseResult = { ok: true } | { ok: false; reason: string }
export type WorkerCwdLeaseManager = {
  acquire(jobId: string, cwd: string, write: boolean): WorkerCwdLeaseResult | Promise<WorkerCwdLeaseResult>
  release(jobId: string): void | Promise<void>
}
/**
 * One entry of the per-agent owner index. The field is the lease key; the value is
 * `<token> <owner incarnation JSON>`, written with the active guard and removed with it.
 */
export type WorkerCwdLeaseOwnerEntry = { indexKey: string; entry: string }

export type WorkerCwdLeaseStore = {
  acquire(key: string, token: string, ttlMs: number): Promise<boolean>
  renew(key: string, token: string, ttlMs: number): Promise<boolean>
  release(key: string, token: string): Promise<unknown>
  activate?(key: string, token: string, owner?: WorkerCwdLeaseOwnerEntry): Promise<boolean>
  confirmStopped?(key: string, token: string, indexKey?: string): Promise<boolean>
  /** Owner index entries of one agent: lease key and raw entry. */
  listOwned?(indexKey: string): Promise<Array<{ key: string; entry: string }>>
  /** Clear the guard and owner of an ended incarnation. True when the guard was cleared. */
  recover?(key: string, token: string, indexKey: string, entry: string): Promise<boolean>
}

/** Per-agent owner index of active guards; never a lease key (those end in a 64-hex digest). */
export function workerCwdLeaseOwnerIndexKey(agentId: string): string {
  return `${WORKER_CWD_LEASE_SCHEMA}:owners:${agentId}`
}

const WORKER_CWD_LEASE_KEY = /^alloyium\.worker\.cwd-lease\.v1:[0-9a-f]{64}$/
const LEASE_TOKEN = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/

/** Parse an owner index entry. Anything else is kept, never recovered. */
export function parseWorkerCwdLeaseOwnerEntry(entry: string): { token: string; owner: ProcessIncarnation } | null {
  const space = entry.indexOf(' ')
  if (space < 0) return null
  const token = entry.slice(0, space)
  if (!LEASE_TOKEN.test(token)) return null
  try {
    const owner = parseProcessIncarnation(JSON.parse(entry.slice(space + 1)))
    return owner ? { token, owner } : null
  } catch { return null }
}

const ACQUIRE = `-- worker-cwd-lease-acquire-v2
if redis.call('EXISTS', KEYS[2]) == 1 then return 0 end
local result = redis.call('SET', KEYS[1], ARGV[1], 'NX', 'PX', ARGV[2])
if result then return 1 end
return 0`
const ACTIVATE = `-- worker-cwd-lease-activate-v1
if redis.call('GET', KEYS[1]) ~= ARGV[1] then return 0 end
local guard = redis.call('GET', KEYS[2])
if guard and guard ~= ARGV[1] then return 0 end
redis.call('SET', KEYS[2], ARGV[1])
return 1`
const CONFIRM_STOPPED = `-- worker-cwd-lease-stop-confirm-v1
local guard = redis.call('GET', KEYS[1])
if guard and guard ~= ARGV[1] then return 0 end
redis.call('DEL', KEYS[1])
return 1`
const RENEW = `-- worker-cwd-lease-renew-v1
if redis.call('GET', KEYS[1]) ~= ARGV[1] then return 0 end
return redis.call('PEXPIRE', KEYS[1], ARGV[2])`
const RELEASE = `-- worker-cwd-lease-release-v2
if redis.call('EXISTS', KEYS[2]) == 1 then return 0 end
if redis.call('GET', KEYS[1]) ~= ARGV[1] then return 0 end
return redis.call('DEL', KEYS[1])`
// v2 adds the owner index entry in the same atomic step as the guard.
const ACTIVATE_INDEXED = `-- worker-cwd-lease-activate-v2
if redis.call('GET', KEYS[1]) ~= ARGV[1] then return 0 end
local guard = redis.call('GET', KEYS[2])
if guard and guard ~= ARGV[1] then return 0 end
redis.call('SET', KEYS[2], ARGV[1])
redis.call('HSET', KEYS[3], KEYS[1], ARGV[2])
return 1`
const CONFIRM_STOPPED_INDEXED = `-- worker-cwd-lease-stop-confirm-v2
local guard = redis.call('GET', KEYS[1])
if guard and guard ~= ARGV[1] then return 0 end
redis.call('DEL', KEYS[1])
local entry = redis.call('HGET', KEYS[2], ARGV[2])
if entry and string.sub(entry, 1, #ARGV[1] + 1) == ARGV[1] .. ' ' then redis.call('HDEL', KEYS[2], ARGV[2]) end
return 1`
// Only the exact index entry authorizes recovery; a guard or owner with another token stays.
const RECOVER = `-- worker-cwd-lease-recover-v1
if redis.call('HGET', KEYS[3], KEYS[1]) ~= ARGV[2] then return 0 end
local cleared = 0
if redis.call('GET', KEYS[2]) == ARGV[1] then redis.call('DEL', KEYS[2]); cleared = 1 end
if redis.call('GET', KEYS[1]) == ARGV[1] then redis.call('DEL', KEYS[1]) end
redis.call('HDEL', KEYS[3], KEYS[1])
return cleared`

export class RedisWorkerCwdLeaseStore implements WorkerCwdLeaseStore {
  constructor(private redis: () => { send(command: string, args: string[]): Promise<unknown> }) {}
  async acquire(key: string, token: string, ttlMs: number): Promise<boolean> {
    return Number(await this.redis().send('EVAL', [ACQUIRE, '2', key, `${key}:active`, token, String(ttlMs)])) === 1
  }
  async activate(key: string, token: string, owner?: WorkerCwdLeaseOwnerEntry): Promise<boolean> {
    const args = owner ? [ACTIVATE_INDEXED, '3', key, `${key}:active`, owner.indexKey, token, owner.entry]
      : [ACTIVATE, '2', key, `${key}:active`, token]
    return Number(await this.redis().send('EVAL', args)) === 1
  }
  async confirmStopped(key: string, token: string, indexKey?: string): Promise<boolean> {
    const args = indexKey ? [CONFIRM_STOPPED_INDEXED, '2', `${key}:active`, indexKey, token, key]
      : [CONFIRM_STOPPED, '1', `${key}:active`, token]
    return Number(await this.redis().send('EVAL', args)) === 1
  }
  async listOwned(indexKey: string): Promise<Array<{ key: string; entry: string }>> {
    const flat = await this.redis().send('HGETALL', [indexKey])
    const pairs: Array<{ key: string; entry: string }> = []
    if (Array.isArray(flat)) {
      for (let i = 0; i + 1 < flat.length; i += 2) pairs.push({ key: String(flat[i]), entry: String(flat[i + 1]) })
    } else if (flat && typeof flat === 'object') {
      // RESP3 clients return a map for HGETALL.
      for (const [key, entry] of Object.entries(flat as Record<string, unknown>)) pairs.push({ key, entry: String(entry) })
    }
    return pairs
  }
  async recover(key: string, token: string, indexKey: string, entry: string): Promise<boolean> {
    return Number(await this.redis().send('EVAL', [RECOVER, '3', key, `${key}:active`, indexKey, token, entry])) === 1
  }
  async renew(key: string, token: string, ttlMs: number): Promise<boolean> {
    return Number(await this.redis().send('EVAL', [RENEW, '1', key, token, String(ttlMs)])) === 1
  }
  async release(key: string, token: string): Promise<unknown> {
    return this.redis().send('EVAL', [RELEASE, '2', key, `${key}:active`, token])
  }
}

type SharedLease = {
  jobId: string; key: string; token: string; ttlMs: number; expiresAt: number; lost: boolean
  active: boolean; stopConfirmed: boolean; releaseRequested: boolean
  timer?: ReturnType<typeof setTimeout>
  renewal?: Promise<boolean>
  confirmation?: Promise<void>
}
type SharedLeaseOptions = {
  store: WorkerCwdLeaseStore
  readTtlMs: () => Promise<number>
  identifyTree?: (cwd: string) => string
  now?: () => number
  onLost?: (jobId: string, remainingMs: number, isCurrent: () => boolean) => Promise<void> | void
  /**
   * Record each active guard under this agent with the incarnation that set it. After a
   * process death, the next incarnation can then prove the writer stopped and clear the guard.
   */
  owner?: { agentId: string; incarnation: () => Promise<ProcessIncarnation | null> }
}

export type WorkerCwdLeaseRecovery = { recovered: number; kept: number }

async function boundedLeaseCall<T>(call: () => Promise<T>, ms: number): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined
  try {
    return await Promise.race([Promise.resolve().then(call), new Promise<never>((_, reject) => {
      timer = setTimeout(() => reject(new Error('cwd-lease-store-timeout')), ms)
    })])
  } finally { if (timer) clearTimeout(timer) }
}

/** Shared exclusion is authoritative; the local map also covers pending acquisitions. */
export class SharedWorkerCwdLeases implements WorkerCwdLeaseManager {
  private local: WorkerCwdLeases
  private identifyTree: (cwd: string) => string
  private jobs = new Map<string, SharedLease>()
  private now: () => number
  constructor(private options: SharedLeaseOptions) {
    this.identifyTree = options.identifyTree ?? workerWorkingTree
    this.local = new WorkerCwdLeases(tree => tree)
    this.now = options.now ?? Date.now
  }

  async acquire(jobId: string, cwd: string, write: boolean): Promise<WorkerCwdLeaseResult> {
    let tree: string
    try { tree = this.identifyTree(cwd) }
    catch { return { ok: false, reason: 'cwd-lease-unavailable' } }
    const local = this.local.acquire(jobId, tree, write)
    if (!local.ok) return local
    let lease: SharedLease | undefined
    try {
      const ttlMs = workerCwdLeaseTtlSchema.parse(await this.options.readTtlMs())
      const key = workerCwdLeaseKey(tree)
      lease = { jobId, key, token: randomUUID(), ttlMs, expiresAt: this.now() + ttlMs, lost: false, active: false, stopConfirmed: false, releaseRequested: false }
      const acquired = await boundedLeaseCall(() => this.options.store.acquire(key, lease!.token, ttlMs), Math.floor(ttlMs / 3))
      if (!acquired) return { ok: false, reason: 'cwd-lease-conflict' }
      if (this.now() >= lease.expiresAt) return { ok: false, reason: 'cwd-lease-unavailable' }
      this.jobs.set(jobId, lease)
      this.schedule(lease)
      return { ok: true }
    } catch { return { ok: false, reason: 'cwd-lease-unavailable' } }
    finally {
      if (!this.jobs.has(jobId)) {
        this.local.release(jobId)
        if (lease) await this.releaseOwner(lease)
      }
    }
  }

  private schedule(lease: SharedLease): void {
    if (this.jobs.get(lease.jobId) !== lease || lease.lost) return
    if (lease.timer) clearTimeout(lease.timer)
    lease.timer = setTimeout(() => { if (this.jobs.get(lease.jobId) === lease) void this.renew(lease.jobId) }, Math.floor(lease.ttlMs / 3))
    lease.timer.unref?.()
  }

  private lose(lease: SharedLease): false {
    if (lease.lost || this.jobs.get(lease.jobId) !== lease) return false
    lease.lost = true
    if (lease.timer) clearTimeout(lease.timer)
    void Promise.resolve().then(() => {
      const isCurrent = () => this.jobs.get(lease.jobId) === lease
      if (isCurrent()) return this.options.onLost?.(lease.jobId, Math.max(0, lease.expiresAt - this.now()), isCurrent)
    }).catch(() => {})
    return false
  }

  async renew(jobId: string): Promise<boolean> {
    const lease = this.jobs.get(jobId)
    if (!lease || lease.lost) return false
    if (this.now() >= lease.expiresAt) return this.lose(lease)
    if (lease.renewal) return lease.renewal
    lease.renewal = this.renewOwner(lease).finally(() => { lease.renewal = undefined })
    return lease.renewal
  }

  private async renewOwner(lease: SharedLease): Promise<boolean> {
    try {
      const remaining = lease.expiresAt - this.now()
      const ttlMs = workerCwdLeaseTtlSchema.parse(await boundedLeaseCall(this.options.readTtlMs, remaining))
      const at = this.now()
      if (at >= lease.expiresAt) return this.lose(lease)
      const renewed = await boundedLeaseCall(() => this.options.store.renew(lease.key, lease.token, ttlMs),
        Math.min(Math.floor(lease.ttlMs / 3), lease.expiresAt - at))
      if (!renewed || this.now() >= lease.expiresAt || this.now() >= at + ttlMs) return this.lose(lease)
      if (this.jobs.get(lease.jobId) !== lease) return false
      lease.ttlMs = ttlMs; lease.expiresAt = at + ttlMs
      this.schedule(lease)
      return true
    } catch { return this.lose(lease) }
  }

  async verify(jobId: string): Promise<void> {
    if (this.needsStopProof(jobId)) throw new Error('cwd-lease-turn-unconfirmed')
    const previous = this.jobs.get(jobId)
    if (previous?.active && previous.stopConfirmed) {
      await this.confirmStopped(jobId)
      if (previous.active) throw new Error('cwd-lease-stop-confirmation-pending')
    }
    if (!await this.renew(jobId)) throw new Error('cwd-lease-lost')
    const lease = this.jobs.get(jobId)!
    if (!this.options.store.activate) throw new Error('cwd-lease-active-guard-unavailable')
    // An uncertain guard write must also stay quarantined until no-start or terminal proof.
    lease.active = true; lease.stopConfirmed = false
    try {
      const owner = await this.ownerEntry(lease.token)
      const activated = await boundedLeaseCall(() => this.options.store.activate!(lease.key, lease.token, owner), Math.floor(lease.ttlMs / 3))
      if (activated && !lease.lost && this.now() < lease.expiresAt) return
    } catch {}
    this.lose(lease)
    throw new Error('cwd-lease-lost')
  }

  needsStopProof(jobId: string): boolean {
    const lease = this.jobs.get(jobId)
    return lease?.active === true && !lease.stopConfirmed
  }

  /** Only a matched runtime terminal or a proven never-submitted turn may call this. */
  async confirmStopped(jobId: string): Promise<void> {
    const lease = this.jobs.get(jobId)
    if (!lease) return
    lease.stopConfirmed = true
    if (lease.confirmation) return lease.confirmation
    lease.confirmation = this.confirmOwnerStop(lease).finally(() => { lease.confirmation = undefined })
    return lease.confirmation
  }

  private async confirmOwnerStop(lease: SharedLease): Promise<void> {
    if (lease.active) {
      try {
        if (!this.options.store.confirmStopped) return
        const indexKey = this.options.owner ? workerCwdLeaseOwnerIndexKey(this.options.owner.agentId) : undefined
        await boundedLeaseCall(() => this.options.store.confirmStopped!(lease.key, lease.token, indexKey), Math.floor(lease.ttlMs / 3))
        lease.active = false
      } catch { this.scheduleStopReconciliation(lease); return }
    }
    if (lease.releaseRequested) await this.release(lease.jobId)
  }

  private scheduleStopReconciliation(lease: SharedLease): void {
    if (this.jobs.get(lease.jobId) !== lease) return
    if (lease.timer) clearTimeout(lease.timer)
    lease.timer = setTimeout(() => { if (this.jobs.get(lease.jobId) === lease) void this.confirmStopped(lease.jobId) }, Math.floor(lease.ttlMs / 3))
    lease.timer.unref?.()
  }

  private async releaseOwner(lease: SharedLease): Promise<void> {
    try { await boundedLeaseCall(() => this.options.store.release(lease.key, lease.token), Math.floor(lease.ttlMs / 3)) }
    catch { /* The expiring owner token remains closed to new owners until Redis expires it. */ }
  }

  async release(jobId: string): Promise<void> {
    const lease = this.jobs.get(jobId)
    if (!lease) { this.local.release(jobId); return }
    lease.releaseRequested = true
    if (lease.active) {
      if (lease.stopConfirmed) { await this.confirmStopped(jobId); return }
      // TTL expiry and interrupt acknowledgement do not prove that the old writer stopped.
      if (lease.timer) clearTimeout(lease.timer)
      return
    }
    this.jobs.delete(jobId); this.local.release(jobId)
    if (lease.timer) clearTimeout(lease.timer)
    await this.releaseOwner(lease)
  }

  /** The owner index entry for a guard, or undefined when this manager keeps no index. */
  private async ownerEntry(token: string): Promise<WorkerCwdLeaseOwnerEntry | undefined> {
    const owner = this.options.owner
    if (!owner) return undefined
    const self = await owner.incarnation().catch(() => null)
    return self ? { indexKey: workerCwdLeaseOwnerIndexKey(owner.agentId), entry: `${token} ${JSON.stringify(self)}` } : undefined
  }

  /**
   * Clear the active guards that an ended incarnation of this agent left behind.
   *
   * The guard keeps a checkout closed until a confirmed stop, and only the token holder can
   * confirm. A process that dies mid-turn loses the token, so the guard stayed forever and every
   * later job for that checkout was refused with `cwd-lease-conflict`. A container restart ends
   * every process of the old incarnation, so the writer is provably stopped. Run this once at
   * startup, before admission opens. Guards of live or unprovable owners are kept.
   */
  async recoverEndedIncarnations(): Promise<WorkerCwdLeaseRecovery> {
    const { owner, store } = this.options
    if (!owner || !store.listOwned || !store.recover) return { recovered: 0, kept: 0 }
    const self = await owner.incarnation().catch(() => null)
    if (!self) return { recovered: 0, kept: 0 }
    const indexKey = workerCwdLeaseOwnerIndexKey(owner.agentId)
    let recovered = 0, kept = 0
    for (const { key, entry } of await store.listOwned(indexKey)) {
      const parsed = parseWorkerCwdLeaseOwnerEntry(entry)
      if (!WORKER_CWD_LEASE_KEY.test(key) || !parsed || !incarnationEnded(parsed.owner, self)) { kept++; continue }
      if (await store.recover(key, parsed.token, indexKey, entry)) recovered++
    }
    return { recovered, kept }
  }
}
