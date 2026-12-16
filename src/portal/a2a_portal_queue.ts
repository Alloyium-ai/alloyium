// a2a_portal_queue.ts — read-only portal view of the one-shot job queue (oneshot:*).
//
// PURE module: no import-time side effects, no socket, no bus join. Safe to import from `bun test`.
//
// The view is the operator's browser front end for the one-shot queue that
// oneshot-dispatcher owns. It reads, and never writes:
//
//   SMEMBERS  oneshot:index:<state>      the per-state index sets (the queue's cache)
//   HGETALL   oneshot:job:<id>           the job hash (the queue's truth)
//   GET       oneshot:slot:<alias>:<n>   the alias slot keys (the queue's cap)
//   EXISTS    oneshot:dispatcher:lock    the single-instance lock
//   XLEN      oneshot:results            the result event stream
//
// It never SCANs the keyspace per request (the dispatcher's recovery sweep does
// that; a browser must not), never touches the A2A bus, and never reads a token
// or a prompt: a job's prompt is a file the view shows by PATH ONLY.
//
// The field names and semantics follow the queue's own store and model
// (oneshot-queue-store / oneshot-queue-model): one hash per job, one set per
// state, `oneshot:slot:<alias>:<n>` claims with a TTL, `oneshot:dispatcher:lock`
// for the single dispatcher, `oneshot:results` for the published events.
//
// The Redis URL is the view's own (`PORTAL_ONESHOT_REDIS_URL`). It deliberately
// never falls back to the A2A bus REDIS_URL: pointing the view at the bus
// without the queue would make a not-configured view look like a broken one.

export const ONESHOT_STATES = ['queued', 'running', 'done', 'failed', 'cancelled'] as const
export type OneShotState = (typeof ONESHOT_STATES)[number]

// The display order the portal groups a job list in: what is running, what is
// next, then the terminal outcomes, oldest-queue-first within a state.
export const ONESHOT_STATE_ORDER: OneShotState[] = ['running', 'queued', 'done', 'failed', 'cancelled']

// Public installations have no implicit fleet slot capacity.
export const DEFAULT_ONESHOT_CAPACITY = ''
export const DEFAULT_ONESHOT_PREFIX = 'oneshot:'
export const DEFAULT_ONESHOT_LIMIT = 100
export const MAX_ONESHOT_LIMIT = 500
// The short cache that keeps N browsers from multiplying the queue bus's load:
// 2-5 s is the bound the view is held to.
export const DEFAULT_ONESHOT_CACHE_MS = 3_000
export const MIN_ONESHOT_CACHE_MS = 2_000
export const MAX_ONESHOT_CACHE_MS = 5_000
// "Recent" terminal jobs for the portal: the last 24 hours.
export const DEFAULT_ONESHOT_RECENT_MS = 24 * 3_600 * 1_000
// The error a terminal row shows is bounded: it is a log line, not a data channel.
export const LAST_ERROR_MAX = 240
// The head a row shows: 12 hex characters, enough to identify, short to scan.
export const HEAD_VIEW_LEN = 12

/**
 * A job row for the portal: a bounded whitelist of the job hash's fields.
 *
 * The whitelist is deliberate — the hash also carries the result event JSON,
 * the idempotency key, the slot stamp and internal bookkeeping, none of which
 * belongs in a browser, and the prompt is a file the view shows by path only.
 */
export interface OneShotJobView {
  id: string
  state: OneShotState
  kind: string
  role: string
  alias: string
  repo: string
  pr: string
  base: string
  branch: string
  /** First 12 characters of the job's head, empty when the job has none. */
  head: string
  priority: number
  attempts: number
  created_at: number
  started_at: number
  finished_at: number
  /** How long the job has been in its current stage (running since start, queued since created, finished ago). */
  age_ms: number
  /** The run's duration (finished - started), 0 when either edge is unknown. */
  duration_ms: number
  exit: number | null
  status: string
  /** The queue's bounded reason for the job's last failure or cancel. */
  last_error: string
  verdict: string
  /** The posted PR URL, when the queue recorded one. */
  pr_url: string
  task: string
  /** The prompt file's path. The prompt's content never leaves the queue. */
  prompt_file: string
}

export interface OneShotAliasSummary {
  alias: string
  capacity: number
  /** Running jobs the queue holds on this alias (the queue's own count). */
  running: number
  /** Slot keys this alias holds right now (the cap's own count). */
  slots: { held: number; holders: Record<string, string> }
}

export interface OneShotSummary {
  configured: true
  generated_at: number
  /** True when this answer came from the short cache, not a fresh read. */
  cached: boolean
  lock: { active: boolean }
  results_stream_len: number
  states: Record<OneShotState, number>
  aliases: OneShotAliasSummary[]
}

export interface OneShotJobsResult {
  state: OneShotState | 'all'
  jobs: OneShotJobView[]
  limit: number
  /** Every id the index sets named for the requested state(s), before the bound. */
  total: number
  /** True when the bound cut the list short. */
  truncated: boolean
  cached: boolean
  generated_at: number
}

/**
 * The Redis seam the view reads through: anything with a raw command send.
 * Bun's RedisClient satisfies it; the tests use an in-process stand-in, so no
 * test can touch the live bus.
 */
export interface OneShotRedis {
  send(command: string, args: readonly unknown[]): Promise<unknown>
}

/** A named failure the portal maps to an HTTP status. */
export class OneShotQueueError extends Error {
  constructor(public code: 'unreachable' | 'bad_request' | 'capacity_unreadable', message: string) {
    super(message)
  }
}

/** Budgets come from the same audited revision as the capacity map. */
export interface OneShotReadBudget {
  max_slots_per_alias: number
  total_slot_budget: number
  max_aliases: number
  slot_read_chunk_size: number
}

export interface OneShotQueueCapacity extends OneShotReadBudget {
  capacities: Record<string, number>
}

/** Check configured bounds before caching, allocating slot chunks or sending commands. */
export function readableOneShotCapacity(capacity: Record<string, number>, budget?: OneShotReadBudget): Array<[string, number]> {
  const refuse = (message: string): never => { throw new OneShotQueueError('capacity_unreadable', message) }
  // Exact integers are a language invariant, not an operational ceiling.
  const exact = (n: unknown): n is number => Number.isSafeInteger(n) && (n as number) >= 0
  if (!budget) {
    if (Object.keys(capacity).length) refuse('queue read budgets are not configured')
    return []
  }
  // Array.from produces a JavaScript Array, whose language maximum length is 2**32 - 1.
  if (budget.slot_read_chunk_size > 2 ** 32 - 1) refuse('queue chunks exceed the JavaScript array length invariant')
  if (![budget.max_slots_per_alias, budget.total_slot_budget, budget.max_aliases, budget.slot_read_chunk_size].every(exact)
    || budget.slot_read_chunk_size === 0) refuse('queue read budgets must be exact integers with a positive chunk size')
  const entries: Array<[string, number]> = []
  let total = 0
  for (const alias in capacity) {
    if (!Object.hasOwn(capacity, alias)) continue
    const cap = capacity[alias]
    if (!exact(cap) || cap > budget.max_slots_per_alias) refuse('queue capacity exceeds the configured alias bound')
    total += cap
    if (!Number.isSafeInteger(total) || total > budget.total_slot_budget) refuse('queue capacity exceeds the configured slot read budget')
    if (entries.length >= budget.max_aliases) refuse('queue capacity exceeds the configured alias read budget')
    entries.push([alias, cap])
  }
  return entries
}

/**
 * Parse explicit legacy per-alias capacity for offline import and callers.
 *
 * An absent or empty value has no capacity. Entries
 * are `alias=N` pairs separated by commas; a malformed pair is dropped rather
 * than taking the list down, and an alias the operator named twice keeps its
 * last value.
 */
export function parseOneShotCapacity(raw: string | undefined): Record<string, number> {
  const text = raw == null || raw.trim() === '' ? DEFAULT_ONESHOT_CAPACITY : raw
  const out: Record<string, number> = {}
  for (const part of text.split(',')) {
    const m = part.trim().match(/^([A-Za-z0-9._-]+)=(\d+)$/)
    if (!m) continue
    const capacity = Number(m[2])
    if (Number.isSafeInteger(capacity) && capacity >= 0 && !['__proto__', 'constructor', 'prototype'].includes(m[1])) out[m[1]] = capacity
  }
  return out
}

/**
 * The list bound: a whole number from 1 to MAX_ONESHOT_LIMIT.
 *
 * Args:
 *   raw: The caller's `limit`, a number or its string form.
 *   fallback: The bound when raw is empty; defaults to DEFAULT_ONESHOT_LIMIT.
 *
 * Returns:
 *   The bound, or null when raw is present but not a usable whole number
 *   (the portal answers that 400, not with a guess).
 */
export function boundedOneShotLimit(raw: unknown, fallback: number = DEFAULT_ONESHOT_LIMIT): number | null {
  if (raw == null || raw === '') return fallback
  const n = Number(raw)
  if (!Number.isFinite(n) || !Number.isInteger(n)) return null
  return Math.min(MAX_ONESHOT_LIMIT, Math.max(1, n))
}

/**
 * The cache bound: the short window the view answers from.
 */
export function boundedOneShotCacheMs(raw: unknown, fallback: number = DEFAULT_ONESHOT_CACHE_MS): number {
  const n = Number(raw)
  if (!Number.isFinite(n)) return fallback
  return Math.min(MAX_ONESHOT_CACHE_MS, Math.max(MIN_ONESHOT_CACHE_MS, Math.trunc(n)))
}

// A job hash arrives as a flat [k, v, k, v] array (the queue's own toJob shape),
// a Map, or a plain object, depending on the client. All three normalize here.
function toJobFlat(raw: unknown): Record<string, string> | null {
  if (raw == null) return null
  if (Array.isArray(raw)) {
    const out: Record<string, string> = {}
    if (raw.length > 0 && Array.isArray(raw[0])) {
      // a pairs array (Object.entries form)
      for (const pair of raw) {
        if (Array.isArray(pair) && pair.length >= 2) out[String(pair[0])] = pair[1] == null ? '' : String(pair[1])
      }
    } else {
      // a flat [k, v, k, v] array (the queue's own toJob form)
      for (let i = 0; i + 1 < raw.length; i += 2) out[String(raw[i])] = raw[i + 1] == null ? '' : String(raw[i + 1])
    }
    return Object.keys(out).length === 0 ? null : out
  }
  if (raw instanceof Map) {
    const out: Record<string, string> = {}
    for (const [k, v] of raw) out[String(k)] = v == null ? '' : String(v)
    return Object.keys(out).length === 0 ? null : out
  }
  if (typeof raw === 'object') {
    const out: Record<string, string> = {}
    for (const [k, v] of Object.entries(raw as Record<string, unknown>)) out[k] = v == null ? '' : String(v)
    return Object.keys(out).length === 0 ? null : out
  }
  return null
}

const num = (v: unknown): number => {
  const n = Number(v)
  return Number.isFinite(n) ? n : 0
}

function boundError(v: string): string {
  return v.length > LAST_ERROR_MAX ? v.slice(0, LAST_ERROR_MAX) + '…' : v
}

/**
 * One raw job hash (or the empty reply for a deleted job) into a bounded row.
 *
 * Args:
 *   raw: The hash, in any of the client's reply shapes.
 *   nowMs: The clock the ages are measured against.
 *
 * Returns:
 *   The bounded row, or null for a missing or un-indexable hash (no id, or a
 *   state the queue does not index). The row never carries a token, the
 *   result event, the idempotency key, the slot stamp, or the prompt's
 *   content — the prompt is a path only.
 */
export function normalizeOneShotJob(raw: unknown, nowMs: number): OneShotJobView | null {
  const flat = toJobFlat(raw)
  if (!flat) return null
  const id = flat.id
  const state = flat.state as OneShotState
  if (!id || !ONESHOT_STATES.includes(state)) return null
  const created = num(flat.created_at)
  const started = num(flat.started_at)
  const finished = num(flat.finished_at)
  let age: number
  if (state === 'running') age = Math.max(0, nowMs - (started || created))
  else if (state === 'queued') age = Math.max(0, nowMs - created)
  else age = finished > 0 ? Math.max(0, nowMs - finished) : 0
  const exitRaw = flat.exit
  const exit = exitRaw != null && exitRaw !== '' && Number.isFinite(Number(exitRaw)) ? Number(exitRaw) : null
  return {
    id,
    state,
    kind: flat.kind ?? '',
    role: flat.role ?? '',
    alias: flat.alias ?? '',
    repo: flat.repo ?? '',
    pr: flat.pr ?? '',
    base: flat.base ?? '',
    branch: flat.branch ?? '',
    head: (flat.head ?? '').slice(0, HEAD_VIEW_LEN),
    priority: num(flat.priority),
    attempts: num(flat.attempts),
    created_at: created,
    started_at: started,
    finished_at: finished,
    age_ms: age,
    duration_ms: finished > 0 && started > 0 ? Math.max(0, finished - started) : 0,
    exit,
    status: flat.status ?? '',
    last_error: boundError(flat.last_error ?? ''),
    verdict: flat.verdict ?? '',
    pr_url: flat.pr_url ?? '',
    task: flat.task ?? '',
    prompt_file: flat.prompt_file ?? '',
  }
}

/**
 * The queue's own order for queued jobs, from the queue's model: highest
 * priority first, then oldest created first, then id, so two jobs of equal
 * priority run in the order they were queued.
 */
export function compareOneShotQueued(a: OneShotJobView, b: OneShotJobView): number {
  if (a.priority !== b.priority) return b.priority - a.priority
  if (a.created_at !== b.created_at) return a.created_at - b.created_at
  return a.id < b.id ? -1 : a.id > b.id ? 1 : 0
}

/** Running jobs: by box, then by how long they have been running. */
function compareOneShotRunning(a: OneShotJobView, b: OneShotJobView): number {
  if (a.alias !== b.alias) return a.alias < b.alias ? -1 : 1
  if (a.started_at !== b.started_at) return a.started_at - b.started_at
  return a.id < b.id ? -1 : a.id > b.id ? 1 : 0
}

/** Terminal jobs: newest finish first. */
function compareOneShotTerminal(a: OneShotJobView, b: OneShotJobView): number {
  if (a.finished_at !== b.finished_at) return b.finished_at - a.finished_at
  return a.id < b.id ? 1 : a.id > b.id ? -1 : 0
}

export interface OneShotGrouped {
  running: OneShotJobView[]
  queued: OneShotJobView[]
  /** Terminal jobs finished inside recentMs, newest first. */
  recent: OneShotJobView[]
}

/**
 * Split a job list into the portal's three sections and order each.
 *
 * Args:
 *   jobs: Bounded job rows.
 *   opts: {nowMs, recentMs} — the clock and the "recent" window (default 24 h).
 */
export function groupOneShotJobs(
  jobs: OneShotJobView[],
  opts: { nowMs?: number; recentMs?: number } = {},
): OneShotGrouped {
  const now = opts.nowMs ?? Date.now()
  const recentMs = opts.recentMs ?? DEFAULT_ONESHOT_RECENT_MS
  const running: OneShotJobView[] = []
  const queued: OneShotJobView[] = []
  const recent: OneShotJobView[] = []
  for (const j of jobs) {
    if (j.state === 'running') running.push(j)
    else if (j.state === 'queued') queued.push(j)
    else if (j.finished_at > 0 && now - j.finished_at <= recentMs) recent.push(j)
  }
  running.sort(compareOneShotRunning)
  queued.sort(compareOneShotQueued)
  recent.sort(compareOneShotTerminal)
  return { running, queued, recent }
}

interface CacheEntry<T> {
  t: number
  v: T
}

/**
 * The read-only view over one Redis, with the short cache and single-flight
 * that keep N browsers from multiplying the queue bus's load.
 *
 * Args (via OneShotQueueViewOptions):
 *   redis: The Redis seam (Bun's RedisClient, or a test stand-in).
 *   prefix: The queue's key prefix; defaults to `oneshot:`.
 *   capacity: The per-alias slot capacity for the per-box cards.
 *   cacheMs: The short cache window; clamped to 2-5 s.
 *   timeoutMs: The bound one read is held to before it is a failure.
 *   now: The clock, injectable so tests do not sleep.
 */
export interface OneShotQueueViewOptions {
  redis: OneShotRedis
  prefix?: string
  capacity: Record<string, number>
  readBudget?: OneShotReadBudget
  liveCapacity?: () => Promise<OneShotQueueCapacity | null>
  cacheMs?: number
  timeoutMs?: number
  now?: () => number
}

export class OneShotQueueView {
  private redis: OneShotRedis
  private prefix: string
  private capacity: Record<string, number>
  private readBudget?: OneShotReadBudget
  private liveCapacity?: () => Promise<OneShotQueueCapacity | null>
  private cacheMs: number
  private timeoutMs: number
  private now: () => number
  private summaryCacheKey: string | null = null
  private cache = new Map<string, CacheEntry<unknown>>()
  private inFlight = new Map<string, Promise<unknown>>()

  constructor(opts: OneShotQueueViewOptions) {
    if (!opts.redis || typeof opts.redis.send !== 'function') {
      throw new OneShotQueueError('bad_request', 'the view needs a redis with a send()')
    }
    this.redis = opts.redis
    this.prefix = opts.prefix ?? DEFAULT_ONESHOT_PREFIX
    if (!this.prefix.endsWith(':')) throw new OneShotQueueError('bad_request', 'the queue prefix must end with ":"')
    this.readBudget = opts.readBudget
    this.capacity = opts.capacity
    this.liveCapacity = opts.liveCapacity
    this.cacheMs = boundedOneShotCacheMs(opts.cacheMs)
    this.timeoutMs = Math.max(500, opts.timeoutMs ?? 4_000)
    this.now = opts.now ?? (() => Date.now())
  }

  /** Drop the short cache (the portal calls this nothing; tests call it). */
  reset(): void {
    this.cache.clear()
  }

  private key(parts: string[]): string {
    return parts.join(':')
  }

  private async call<T>(fn: () => Promise<T>): Promise<T> {
    let timer: ReturnType<typeof setTimeout> | null = null
    const timeout = new Promise<never>((_, reject) => {
      timer = setTimeout(() => reject(new OneShotQueueError('unreachable', 'the queue bus did not answer in time')), this.timeoutMs)
    })
    try {
      // Arm the timeout before invoking the command producer.
      return await Promise.race([Promise.resolve().then(fn), timeout])
    } finally {
      if (timer) clearTimeout(timer)
    }
  }

  /**
   * The bounded job list from the index sets and the job hashes.
   *
   * Args:
   *   opts: {state} one state or all five (default), {limit} the bound
   *        (default 100, max 500; a present-but-bad limit is a bad request,
   *        not a guess).
   *
   * Returns:
   *   The rows in the portal's display order for the requested state(s), cut
   *   to the bound, with the total the index sets named.
   *
   * Throws:
   *   OneShotQueueError: 'bad_request' for a bad state or limit,
   *        'unreachable' when the bus does not answer in time.
   */
  async listJobs(opts: { state?: OneShotState | 'all'; limit?: unknown } = {}): Promise<OneShotJobsResult> {
    const state: OneShotState | 'all' = opts.state == null || opts.state === '' ? 'all' : opts.state
    if (state !== 'all' && !ONESHOT_STATES.includes(state)) {
      throw new OneShotQueueError('bad_request', `state must be one of ${ONESHOT_STATES.join(', ')} or empty`)
    }
    const limit = boundedOneShotLimit(opts.limit)
    if (limit === null) throw new OneShotQueueError('bad_request', 'limit must be a whole number from 1 to 500')
    const wanted = state === 'all' ? [...ONESHOT_STATE_ORDER] : [state]
    const ck = this.key(['jobs', state, String(limit)])
    const hit = this.cache.get(ck)
    if (hit && this.now() - hit.t < this.cacheMs) return { ...(hit.v as OneShotJobsResult), cached: true }
    const run = async (): Promise<OneShotJobsResult> => {
      // The index sets first (one round), then the job hashes (a second
      // round, fanned out): two bounded rounds, never a SCAN.
      const idSets = await this.call(async () =>
        Promise.all(wanted.map(async (s) => {
          const ids = await this.redis.send('SMEMBERS', [`${this.prefix}index:${s}`])
          return (Array.isArray(ids) ? ids : []).map(String)
        })),
      )
      const jobs: OneShotJobView[] = []
      let total = 0
      for (let i = 0; i < wanted.length; i++) {
        total += idSets[i].length
        const hashes = await this.call(async () =>
          Promise.all(idSets[i].map((id) => this.redis.send('HGETALL', [`${this.prefix}job:${id}`]))),
        )
        for (const raw of hashes) {
          const job = normalizeOneShotJob(raw, this.now())
          if (job) jobs.push(job)
        }
      }
      const sectionSort = (s: OneShotState) =>
        s === 'running' ? compareOneShotRunning : s === 'queued' ? compareOneShotQueued : compareOneShotTerminal
      const sorted = state === 'all'
        ? wanted.flatMap((s) => jobs.filter((j) => j.state === s).sort(sectionSort(s)))
        : jobs.sort(sectionSort(state as OneShotState))
      const shown = sorted.slice(0, limit)
      return {
        state,
        jobs: shown,
        limit,
        total,
        truncated: total > shown.length,
        cached: false,
        generated_at: this.now(),
      }
    }
    const out = await this.withCache(ck, run)
    return out
  }

  /**
   * The queue's summary: per-state depth, per-box running against capacity
   * (the queue's own count and the slot keys' own count), the dispatcher lock,
   * and the result stream's length.
   *
   * Throws:
   *   OneShotQueueError: 'capacity_unreadable' before any read for unsafe capacity,
   *        'unreachable' when the bus does not answer in time.
   */
  async summary(): Promise<OneShotSummary> {
    // Capture one configuration revision for both slot reads and their labels.
    let configuration: OneShotQueueCapacity | null = null
    try { configuration = this.liveCapacity ? await this.liveCapacity() : null } catch (error) {
      if (this.summaryCacheKey) this.cache.delete(this.summaryCacheKey)
      this.summaryCacheKey = null
      throw error
    }
    const capacity = this.liveCapacity ? configuration?.capacities ?? {} : this.capacity
    const budget = this.liveCapacity ? configuration ?? undefined : this.readBudget
    const capacityEntries = readableOneShotCapacity(capacity, budget)
    const ck = this.key(['summary', JSON.stringify([capacityEntries, budget])])
    if (this.summaryCacheKey && this.summaryCacheKey !== ck) this.cache.delete(this.summaryCacheKey)
    this.summaryCacheKey = ck
    const hit = this.cache.get(ck)
    if (hit && this.now() - hit.t < this.cacheMs) return { ...(hit.v as OneShotSummary), cached: true }
    const run = async (): Promise<OneShotSummary> => {
      let reading = true
      const aliases: OneShotAliasSummary[] = []
      const readSlots = async (): Promise<void> => {
        for (const [alias, cap] of capacityEntries) {
          const holders: Record<string, string> = {}
          // Allocate only a configured chunk, even for large accepted aliases.
          for (let start = 0; start < cap;) {
            if (!reading) throw new OneShotQueueError('unreachable', 'the queue read timed out')
            const size = Math.min(budget!.slot_read_chunk_size, cap - start)
            const rows = await Promise.all(Array.from({ length: size }, (_, n) =>
              this.redis.send('GET', [`${this.prefix}slot:${alias}:${start + n}`]),
            ))
            rows.forEach((who, n) => {
              if (who != null && who !== '') holders[String(start + n)] = String(who)
            })
            start += size
          }
          aliases.push({ alias, capacity: cap, running: 0, slots: { held: Object.keys(holders).length, holders } })
        }
      }
      const { countsRaw: stateCounts, lockRaw: lockVal, lenRaw: streamLen, runningSet: runningIds } = await this.call(async () => {
        const [countsRaw, lockRaw, lenRaw, runningSet] = await Promise.all([
          Promise.all(ONESHOT_STATES.map((s) => this.redis.send('SCARD', [`${this.prefix}index:${s}`]))),
          this.redis.send('EXISTS', [`${this.prefix}dispatcher:lock`]),
          this.redis.send('XLEN', [`${this.prefix}results`]),
          this.redis.send('SMEMBERS', [`${this.prefix}index:running`]),
          readSlots(),
        ])
        return { countsRaw, lockRaw, lenRaw, runningSet: (Array.isArray(runningSet) ? runningSet : []).map(String) }
      }).finally(() => { reading = false })
      // The running count per alias comes from the running set's own hashes,
      // the slot held count from the slot keys: the queue's count and the
      // cap's count, side by side.
      const runningJobs = await this.call(async () =>
        Promise.all(runningIds.map((id) => this.redis.send('HGETALL', [`${this.prefix}job:${id}`]))),
      )
      const states = {} as Record<OneShotState, number>
      ONESHOT_STATES.forEach((s, i) => {
        states[s] = Number(stateCounts[i]) || 0
      })
      const runningByAlias: Record<string, number> = {}
      for (const raw of runningJobs) {
        const flat = toJobFlat(raw)
        const alias = flat?.alias
        if (alias) runningByAlias[alias] = (runningByAlias[alias] ?? 0) + 1
      }
      for (const alias of aliases) alias.running = runningByAlias[alias.alias] ?? 0
      return {
        configured: true,
        generated_at: this.now(),
        cached: false,
        lock: { active: Number(lockVal) > 0 },
        results_stream_len: Number(streamLen) || 0,
        states,
        aliases,
      }
    }
    return (await this.withCache(ck, run, () => this.summaryCacheKey === ck)) as OneShotSummary
  }

  private async withCache<T>(ck: string, run: () => Promise<T>, shouldCache: () => boolean = () => true): Promise<T> {
    const pending = this.inFlight.get(ck)
    if (pending) return (await pending) as T
    let settled: Promise<T>
    settled = (async () => {
      const v = await run()
      // A superseded summary may finish late; do not retain its obsolete capacity.
      if (shouldCache()) this.cache.set(ck, { t: this.now(), v })
      return v
    })().finally(() => {
      this.inFlight.delete(ck)
    })
    this.inFlight.set(ck, settled)
    return settled
  }
}

export interface OneShotQueueViewFactoryOptions {
  redisUrl: string | undefined
  capacityRaw?: string
  readBudget?: OneShotReadBudget
  liveCapacity?: () => Promise<OneShotQueueCapacity | null>
  prefix?: string
  cacheMs?: unknown
  timeoutMs?: number
  now?: () => number
  /** How the view gets its connection; the portal passes Bun's RedisClient, tests pass a stand-in. */
  connect?: (url: string) => OneShotRedis | Promise<OneShotRedis>
}

export interface OneShotQueueViewFactory {
  /** False with a named reason when the view is off (no URL, or a bad one). */
  configured: boolean
  reason?: string
  view: OneShotQueueView | null
  /** The error name the portal answers a not-configured view with. */
  error: string | null
}

/**
 * Build the portal's view from its own env, or a named refusal.
 *
 * The URL is the view's own and never the A2A bus's: no URL is a not-
 * configured view (the page says so), not a broken one. A URL that is not a
 * redis URL is refused at build time, so the view cannot be pointed at the
 * bus by accident. A prefix that does not end with ':' is refused the same
 * way: the portal builds this factory at module top level, so a constructor
 * throw there would crash the whole process at startup, not just the view.
 */
export function buildOneShotQueueView(opts: OneShotQueueViewFactoryOptions): OneShotQueueViewFactory {
  const url = (opts.redisUrl ?? '').trim()
  if (!url) return { configured: false, reason: 'no_redis_url', view: null, error: 'queue_view_not_configured' }
  if (!/^redis(?:s)?:\/\/\S+$/i.test(url)) {
    return { configured: false, reason: 'bad_redis_url', view: null, error: 'queue_view_not_configured' }
  }
  if (!opts.connect) return { configured: false, reason: 'no_connect', view: null, error: 'queue_view_not_configured' }
  // The prefix is validated here, before the constructor: empty takes the
  // default, and a malformed prefix (no trailing ':') is the named refusal,
  // never a throw.
  const prefix = (opts.prefix ?? '').trim() || DEFAULT_ONESHOT_PREFIX
  if (!prefix.endsWith(':')) {
    return { configured: false, reason: 'bad_prefix', view: null, error: 'queue_view_not_configured' }
  }
  let connectP: Promise<OneShotRedis> | null = null
  const view = new OneShotQueueView({
    redis: {
      send: async (command: string, args: readonly unknown[]) => {
        // The connection is single-flighted: a summary's parallel reads all share
        // the one connect, instead of each racing the null check.
        if (!connectP) connectP = opts.connect!(url)
        const c = await connectP
        return c.send(command, args)
      },
    },
    prefix,
    capacity: parseOneShotCapacity(opts.capacityRaw),
    readBudget: opts.readBudget,
    liveCapacity: opts.liveCapacity,
    cacheMs: boundedOneShotCacheMs(opts.cacheMs),
    timeoutMs: opts.timeoutMs,
    now: opts.now,
  })
  return { configured: true, view, error: null }
}
