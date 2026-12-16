// a2a_portal_oneshot_relay.ts — push one-shot terminal job events to the requester's A2A inbox.
//
// PURE module: no import-time side effects, no socket, no bus join. Safe to import from `bun test`.
//
// The one-shot fleet queue publishes every terminal job outcome (and every intake refusal) on the
// stream `oneshot:results`. Nothing delivered those outcomes to an A2A requester: a requester that
// submitted a job with `requester=<agent id>` had to poll the portal's Queue tab to learn the result
// (ticket 13577, brain note section 4). This module is that consumer:
//
//   GET   oneshot:a2arelay:lastread   the persisted last-read stream id (the checkpoint)
//   XREAD oneshot:results             a capped batch, no consumer group (the dispatcher owns its group)
//   HGET  oneshot:job:<id> repo       the job's repo, which the result event itself does not carry
//   SISMEMBER/SADD/EXPIRE oneshot:a2arelay:sent  the id+status dedupe set with a TTL
//   SET   oneshot:a2arelay:lastread   the checkpoint, advanced after every batch
//
// The relay never writes to the queue's own keys (job hashes, index sets, slots, the intake stream),
// never creates a stream or a consumer group, and never reads a prompt or a token.
//
// Delivery posture: at-most-once per (job id, status). The checkpoint advances even when a send
// fails, so one bad event cannot wedge the loop; a failed send is retried a bounded number of times
// with exponential backoff inside the batch, then logged and dropped. A restart therefore never
// re-notifies an event it already relayed (the dedupe set), and never replays the queue's history
// (a missing checkpoint starts at the stream's tail, not at the beginning).

import { ONESHOT_RESULTS_STREAM, ONESHOT_TERMINAL_STATUSES, normalizeOneshotStatus } from '../taskboard/taskboard_oneshot_queue.ts'
import { DEFAULT_ONESHOT_PREFIX, type OneShotRedis } from './a2a_portal_queue.ts'

/** The schema tag the relayed message body carries, fixed by ticket 13577. */
export const ONESHOT_JOB_TERMINAL_SCHEMA = 'oneshot.job.terminal.v1'

/** The relay's own key suffixes under the queue's prefix. */
export const ONESHOT_RELAY_LASTREAD_SUFFIX = 'a2arelay:lastread'
export const ONESHOT_RELAY_SENT_SUFFIX = 'a2arelay:sent'

/**
 * How long a dedupe member survives.
 *
 * 30 days outlives the results stream itself, so a restart (or a checkpoint reset) cannot
 * re-notify a job the relay already delivered.
 */
export const ONESHOT_RELAY_SENT_TTL_SEC = 2_592_000

/** The stream id a relay starts at when it has no checkpoint: the tail, never the history. */
export const ONESHOT_RELAY_TAIL_ID = '$'
/** The stream id a relay starts at when an operator wants a full replay from the stream's start. */
export const ONESHOT_RELAY_START_ID = '0-0'
/** A stream id: `<milliseconds>-<sequence>`. A checkpoint that is not this is unusable. */
const STREAM_ID_RE = /^\d+-\d+$/

/** Entries read per XREAD. */
export const DEFAULT_ONESHOT_RELAY_BATCH = 100
/** The gap between polls when a batch came up short (no busy-loop). */
export const DEFAULT_ONESHOT_RELAY_POLL_MS = 2_000
/** How many times one event's send is attempted before it is logged and dropped. */
export const DEFAULT_ONESHOT_RELAY_MAX_ATTEMPTS = 3
/** The first retry's backoff; each later retry doubles it. */
export const DEFAULT_ONESHOT_RELAY_RETRY_BASE_MS = 500
/** The largest value an operator may set for each of the above. */
export const MAX_ONESHOT_RELAY_BATCH = 1_000
export const MAX_ONESHOT_RELAY_POLL_MS = 300_000
export const MAX_ONESHOT_RELAY_MAX_ATTEMPTS = 10
export const MAX_ONESHOT_RELAY_RETRY_BASE_MS = 60_000

/** The A2A message type the relay publishes: a one-way `msg`, never a `request`. */
export const ONESHOT_RELAY_MESSAGE_TYPE = 'msg' as const

/** Everything a terminal status can be, lowercased: the five the queue ends a job with. */
const TERMINAL_STATUSES: readonly string[] = ONESHOT_TERMINAL_STATUSES

/** A `oneshot:results` entry with its fields as a plain record. */
export type OneShotRelayEvent = {
  /** The stream entry id (`<ms>-<seq>`); the source of the message's `ts`. */
  entryId: string
  /** The entry's field names mapped to their values (always strings, as Redis sends them). */
  fields: Record<string, string>
}

/** The body of one relayed message: exactly the field set ticket 13577 specifies. */
export type OneShotJobTerminalMessage = {
  schema: string
  id: string
  role: string
  status: string
  exit: string
  verdict: string
  reason: string
  repo: string
  pr: string
  head: string
  job_dir: string
  ts: string
}

/** One outbound direct message the relay hands to the portal's A2A send path. */
export type OneShotRelaySendArgs = {
  to: string
  type: typeof ONESHOT_RELAY_MESSAGE_TYPE
  body: string
}

/** What happened to one event inside a batch. */
export type OneShotRelayOutcome =
  | 'sent'
  | 'failed'
  | 'skipped_non_terminal'
  | 'skipped_no_requester'
  | 'skipped_unknown_requester'
  | 'skipped_already_sent'
  | 'skipped_missing_job_id'

/** The named reasons a batch can fail as a whole, none of which stop the next one. */
export type OneShotRelayRunError = 'checkpoint_unreadable' | 'read_failed'

/** One relay pass: what it read, what it did with it, and where the checkpoint stands. */
export type OneShotRelayRun = {
  /** The checkpoint the pass read from. */
  from: string
  /** The checkpoint the pass left behind (null when it read nothing). */
  to: string | null
  /** Entries the XREAD returned. */
  read: number
  /** Outcome counts for every entry in the batch. */
  counts: Partial<Record<OneShotRelayOutcome, number>>
  /** Set when the pass could not run; the loop retries on the next poll. */
  error?: OneShotRelayRunError
}

/** The relay's operator-facing state, served by the portal's /api/oneshot/relay. */
export type OneShotRelayStatus = {
  running: boolean
  started: boolean
  /** The last checkpoint the relay persisted, empty until it has read a batch. */
  last_id: string
  /** epoch ms of the last pass, 0 before the first. */
  last_run_at: number
  /** epoch ms of the last successful send, 0 before the first. */
  last_send_at: number
  last_error: string
  /** Lifetime counters, so an operator can see a stall without reading logs. */
  sent: number
  skipped: number
  failed: number
  polls: number
  batch: number
  poll_ms: number
  max_attempts: number
}

/** How the relay resolves a requester into a known A2A agent id (the portal uses presence). */
export type KnownAgentIds = () => ReadonlySet<string> | Promise<ReadonlySet<string>>

/** Options {@link OneShotA2ARelay} takes; every operational value is injectable. */
export interface OneShotA2ARelayOptions {
  /** The queue bus: the same seam the read-only queue view uses (a raw command send). */
  redis: OneShotRedis
  /** The known A2A agent ids. An event whose requester is absent from this set is not relayed. */
  knownAgents: KnownAgentIds
  /** The portal's A2A send path. It must reject (throw or return a rejected promise) on failure. */
  send: (args: OneShotRelaySendArgs) => unknown
  /** The queue's key prefix; defaults to the queue's own `oneshot:`. */
  prefix?: string
  /** Entries per XREAD, clamped to 1..MAX_ONESHOT_RELAY_BATCH. */
  batch?: number
  /** The idle poll gap in ms, clamped to 1..MAX_ONESHOT_RELAY_POLL_MS. */
  pollMs?: number
  /** Sends per event before it is dropped, clamped to 1..MAX_ONESHOT_RELAY_MAX_ATTEMPTS. */
  maxAttempts?: number
  /** First retry backoff in ms, clamped to 0..MAX_ONESHOT_RELAY_RETRY_BASE_MS. */
  retryBaseMs?: number
  /** The dedupe set's TTL in seconds. */
  sentTtlSec?: number
  /** The clock, injectable so tests do not sleep. */
  now?: () => number
  /** The backoff sleeper, injectable so tests do not sleep. */
  sleep?: (ms: number) => Promise<void>
  /** The sink for the relay's log lines; the portal passes console.error. */
  log?: (level: 'info' | 'warn' | 'error', message: string, fields?: Record<string, unknown>) => void
}

/**
 * Wrap a log sink so a faulty sink can never break the relay.
 *
 * Args:
 *   sink: The caller's sink; a missing one becomes a no-op.
 *
 * Returns:
 *   A sink that discards anything the caller's sink throws. The sink IS the relay's error channel, so
 *   there is nowhere louder to report a sink fault, and losing a log line must never cost events, a
 *   batch or the checkpoint.
 */
function safeLogSink(sink: OneShotA2ARelayOptions['log']): NonNullable<OneShotA2ARelayOptions['log']> {
  if (!sink) return () => {}
  return (level, message, fields) => {
    try {
      sink(level, message, fields)
    } catch {
      // A sink that cannot write is reported nowhere; see the docstring.
    }
  }
}

/**
 * Read one bounded integer out of configuration.
 *
 * Args:
 *   raw: The configured value — a string from the environment, a number from a caller, or nothing.
 *   fallback: The documented default.
 *   min: The lowest value accepted.
 *   max: The highest value accepted.
 *
 * Returns:
 *   The value clamped to `[min, max]`, or `fallback` when it is absent, blank or not a number.
 *
 * A BLANK string means "not configured" and takes the documented default, NOT `Number('')` (which is 0,
 * and would be clamped to `min`): Compose passes an empty value through when an operator writes
 * `FOO=` in its env file, and a relay that silently drops to a 1-entry batch looks configured while it
 * crawls. Same rule as the Forgejo hook's own reader, which this mirrors.
 */
function clampInt(raw: number | string | undefined, fallback: number, min: number, max: number): number {
  const text = typeof raw === 'number' ? String(raw) : (raw ?? '').trim()
  if (!text) return fallback
  const n = Number(text)
  if (!Number.isFinite(n)) return fallback
  return Math.min(max, Math.max(min, Math.trunc(n)))
}

/**
 * True when a published status ends a job.
 *
 * Args:
 *   status: The `status` field of a `oneshot:results` entry, in any case.
 *
 * Returns:
 *   True for exactly the five terminal statuses the queue ends a job with (`done`, `failed`,
 *   `refused`, `cancelled`, `timed_out`). `retried` and anything unrecognized are NOT terminal:
 *   a relay must not push an infra-retry notice as a job outcome.
 */
export function isTerminalJobStatus(status: unknown): boolean {
  return typeof status === 'string' && TERMINAL_STATUSES.includes(normalizeOneshotStatus(status))
}

/**
 * The dedupe member for one terminal event: the job id and the status it ended with.
 *
 * Args:
 *   id: The queue's job id.
 *   status: The normalized terminal status.
 *
 * Returns:
 *   `<id>#<status>`, so a job that publishes `retried` then `failed` keeps one slot per status
 *   and a re-delivery of the same entry is a duplicate.
 */
export function relayDedupeMember(id: string, status: string): string {
  return `${id}#${normalizeOneshotStatus(status)}`
}

/** Turn a flat `[field, value, ...]` reply array into a record. */
function fieldsToRecord(raw: unknown): Record<string, string> {
  const out: Record<string, string> = {}
  if (!Array.isArray(raw)) return out
  for (let i = 0; i + 1 < raw.length; i += 2) {
    const name = raw[i]
    const value = raw[i + 1]
    if (typeof name === 'string' && name) out[name] = value == null ? '' : String(value)
  }
  return out
}

/**
 * Parse one `XREAD` reply into ordered `oneshot:results` entries.
 *
 * Args:
 *   reply: The raw XREAD reply. RESP2 answers `[[stream, [[id, [f, v, ...]], ...]], ...]`; Bun's
 *     RESP3 client answers `{ [stream]: [[id, [f, v, ...]], ...] }`. Both are accepted, as they are
 *     for the dispatcher's XREADGROUP reply.
 *
 * Returns:
 *   The entries of the results stream in stream order, empty for a null reply (no new events).
 */
export function parseOneShotReadReply(reply: unknown): OneShotRelayEvent[] {
  const streams: unknown[] = Array.isArray(reply)
    ? reply
    : reply && typeof reply === 'object'
      ? Object.entries(reply as Record<string, unknown>)
      : []
  const events: OneShotRelayEvent[] = []
  for (const stream of streams) {
    if (!Array.isArray(stream) || stream.length < 2 || !Array.isArray(stream[1])) continue
    if (String(stream[0]) !== ONESHOT_RESULTS_STREAM) continue
    for (const entry of stream[1]) {
      if (!Array.isArray(entry) || entry.length < 2) continue
      const entryId = typeof entry[0] === 'string' ? entry[0].trim() : ''
      if (!STREAM_ID_RE.test(entryId)) continue
      events.push({ entryId, fields: fieldsToRecord(entry[1]) })
    }
  }
  return events
}

/**
 * The event timestamp a relayed message carries.
 *
 * Args:
 *   event: A parsed results entry.
 *
 * Returns:
 *   An ISO-8601 timestamp. The queue publishes no `ts` field, so the value comes from the stream
 *   entry id's millisecond component (the time the queue's XADD ran); an explicit `ts` or
 *   `finished_at` epoch-milliseconds field wins when a future producer publishes one. Empty when
 *   none of them is a usable epoch, so a consumer can fall back to its own receive time.
 */
export function terminalEventTimestamp(event: OneShotRelayEvent): string {
  for (const candidate of [event.fields.ts, event.fields.finished_at]) {
    const ms = Number(candidate)
    if (candidate && Number.isFinite(ms) && ms > 0) return new Date(ms).toISOString()
  }
  const ms = Number(event.entryId.split('-')[0])
  return Number.isFinite(ms) && ms > 0 ? new Date(ms).toISOString() : ''
}

/**
 * The message body for one terminal event, in the field order ticket 13577 fixes.
 *
 * Args:
 *   event: A parsed results entry whose status is terminal and carries a job id.
 *   repo: The job's repo from `oneshot:job:<id>`, empty when the hash is gone.
 *
 * Returns:
 *   The body: `schema`, `id`, `role`, `status`, `exit`, `verdict`, `reason`, `repo`, `pr`, `head`,
 *   `job_dir`, `ts`. Every field is a string, exactly as the queue published it; a field the event
 *   does not carry is the empty string, never absent, so a consumer parses one stable shape.
 */
export function buildOneShotTerminalMessage(event: OneShotRelayEvent, repo: string): OneShotJobTerminalMessage {
  const f = event.fields
  return {
    schema: ONESHOT_JOB_TERMINAL_SCHEMA,
    id: f.id ?? '',
    role: f.role ?? '',
    status: normalizeOneshotStatus(f.status),
    exit: f.exit ?? '',
    verdict: f.verdict ?? '',
    reason: f.reason ?? '',
    repo: repo ?? '',
    pr: f.pr ?? '',
    head: f.head ?? '',
    job_dir: f.job_dir ?? '',
    ts: terminalEventTimestamp(event),
  }
}

/**
 * The relay: reads `oneshot:results` from a persisted checkpoint and pushes each terminal event to
 * the requester's A2A inbox, once per (job id, status).
 *
 * Concurrency: one pass at a time. The pass is I/O-bound (Redis reads, one NATS publish per event),
 * so it runs on the portal's event loop with no thread and no child process; the timer is unref'd so
 * the relay can never hold the process open. A pass never blocks on a send: each send is attempted
 * at most `maxAttempts` times with a bounded backoff, then logged and dropped, and the checkpoint
 * advances regardless.
 *
 * Example:
 *   const relay = new OneShotA2ARelay({ redis, knownAgents: () => new Set(['agent-orchestrator']), send })
 *   relay.start()          // background loop
 *   await relay.runOnce()  // one pass, for a caller that wants to drive it (or a test)
 */
export class OneShotA2ARelay {
  private readonly redis: OneShotRedis
  private readonly knownAgents: KnownAgentIds
  private readonly send: (args: OneShotRelaySendArgs) => unknown
  private readonly prefix: string
  private readonly batch: number
  private readonly pollMs: number
  private readonly maxAttempts: number
  private readonly retryBaseMs: number
  private readonly sentTtlSec: number
  private readonly now: () => number
  private readonly sleep: (ms: number) => Promise<void>
  private readonly log: (level: 'info' | 'warn' | 'error', message: string, fields?: Record<string, unknown>) => void

  private timer: ReturnType<typeof setTimeout> | null = null
  private started = false
  private inFlight = false
  private closing = false
  private lastId = ''
  private lastRunAt = 0
  private lastSendAt = 0
  private lastError = ''
  private sentCount = 0
  private skippedCount = 0
  private failedCount = 0
  private polls = 0

  constructor(opts: OneShotA2ARelayOptions) {
    if (!opts.redis || typeof opts.redis.send !== 'function') throw new TypeError('the relay needs a redis with a send()')
    if (typeof opts.send !== 'function') throw new TypeError('the relay needs an a2a send()')
    this.redis = opts.redis
    this.knownAgents = opts.knownAgents
    this.send = opts.send
    this.prefix = opts.prefix ?? DEFAULT_ONESHOT_PREFIX
    if (!this.prefix.endsWith(':')) throw new TypeError('the queue prefix must end with ":"')
    this.batch = clampInt(opts.batch, DEFAULT_ONESHOT_RELAY_BATCH, 1, MAX_ONESHOT_RELAY_BATCH)
    this.pollMs = clampInt(opts.pollMs, DEFAULT_ONESHOT_RELAY_POLL_MS, 1, MAX_ONESHOT_RELAY_POLL_MS)
    this.maxAttempts = clampInt(opts.maxAttempts, DEFAULT_ONESHOT_RELAY_MAX_ATTEMPTS, 1, MAX_ONESHOT_RELAY_MAX_ATTEMPTS)
    this.retryBaseMs = clampInt(opts.retryBaseMs, DEFAULT_ONESHOT_RELAY_RETRY_BASE_MS, 0, MAX_ONESHOT_RELAY_RETRY_BASE_MS)
    this.sentTtlSec = clampInt(opts.sentTtlSec, ONESHOT_RELAY_SENT_TTL_SEC, 1, Number.MAX_SAFE_INTEGER)
    this.now = opts.now ?? (() => Date.now())
    this.sleep = opts.sleep ?? ((ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms)))
    this.log = safeLogSink(opts.log)
  }

  /** The key the relay persists its last-read stream id under. */
  get lastreadKey(): string {
    return `${this.prefix}${ONESHOT_RELAY_LASTREAD_SUFFIX}`
  }

  /** The key of the id+status dedupe set. */
  get sentKey(): string {
    return `${this.prefix}${ONESHOT_RELAY_SENT_SUFFIX}`
  }

  /**
   * Start the background loop: one pass immediately, then a pass every `pollMs`.
   *
   * A pass that filled the batch runs again at once, so a backlog drains without multiplying the
   * poll interval. The timer is unref'd, so it never keeps the process alive on its own.
   */
  start(): void {
    if (this.started || this.timer) return
    this.started = true
    this.closing = false
    this.schedule(0)
  }

  /** Stop the loop and forget any scheduled pass. In-flight work of the current pass finishes. */
  stop(): void {
    this.closing = true
    this.started = false
    if (this.timer) clearTimeout(this.timer)
    this.timer = null
  }

  /** The operator-facing state. */
  status(): OneShotRelayStatus {
    return {
      running: this.inFlight,
      started: this.started,
      last_id: this.lastId,
      last_run_at: this.lastRunAt,
      last_send_at: this.lastSendAt,
      last_error: this.lastError,
      sent: this.sentCount,
      skipped: this.skippedCount,
      failed: this.failedCount,
      polls: this.polls,
      batch: this.batch,
      poll_ms: this.pollMs,
      max_attempts: this.maxAttempts,
    }
  }

  private schedule(delayMs: number): void {
    if (this.closing) return
    if (this.timer) clearTimeout(this.timer)
    this.timer = setTimeout(() => {
      this.timer = null
      void this.tick()
    }, Math.max(0, delayMs))
    ;(this.timer as unknown as { unref?: () => void }).unref?.()
  }

  private async tick(): Promise<void> {
    if (this.inFlight) return
    this.inFlight = true
    let read = 0
    try {
      const run = await this.runOnce()
      read = run.read
    } finally {
      this.inFlight = false
      this.schedule(read >= this.batch ? 0 : this.pollMs)
    }
  }

  /**
   * One pass: read a capped batch, relay what qualifies, advance the checkpoint.
   *
   * Returns:
   *   The pass report. A Redis failure is reported in `error` and swallowed: the checkpoint does
   *   not move, so nothing is lost, and the next poll retries. Never throws.
   */
  async runOnce(): Promise<OneShotRelayRun> {
    this.polls += 1
    const run: OneShotRelayRun = { from: '', to: null, read: 0, counts: {} }
    let checkpoint = ''
    try {
      checkpoint = await this.readCheckpoint()
    } catch (e) {
      return this.fail(run, 'checkpoint_unreadable', e)
    }
    run.from = checkpoint
    let events: OneShotRelayEvent[]
    try {
      events = parseOneShotReadReply(await this.redis.send('XREAD', ['COUNT', String(this.batch), 'STREAMS', ONESHOT_RESULTS_STREAM, checkpoint]))
    } catch (e) {
      return this.fail(run, 'read_failed', e)
    }
    this.lastRunAt = this.now()
    if (!events.length) return run
    for (const event of events) {
      const outcome = await this.deliverSafely(event)
      run.counts[outcome] = (run.counts[outcome] ?? 0) + 1
    }
    const last = events[events.length - 1]!.entryId
    run.read = events.length
    run.to = last
    try {
      await this.redis.send('SET', [this.lastreadKey, last])
      this.lastId = last
    } catch (e) {
      this.logError('the relay could not persist its checkpoint', e, { to: last })
    }
    return run
  }

  /**
   * The checkpoint to read from: the persisted stream id, or the stream's tail when none exists.
   *
   * Returns:
   *   A stream id. A missing checkpoint takes the tail (`$`) rather than the start, because the
   *   first pass of a new relay must not re-notify the queue's whole history. A stored value that is
   *   not a stream id is logged and replaced by that same tail, because the alternative is a relay
   *   that never reads again.
   *
   * Raises:
   *   unknown: whatever the Redis read throws. The caller reports it as `checkpoint_unreadable` and
   *     leaves the checkpoint alone.
   */
  private async readCheckpoint(): Promise<string> {
    const raw = await this.redis.send('GET', [this.lastreadKey])
    const text = raw == null ? '' : String(raw).trim()
    if (!text) return ONESHOT_RELAY_TAIL_ID
    if (text === ONESHOT_RELAY_TAIL_ID || text === ONESHOT_RELAY_START_ID || STREAM_ID_RE.test(text)) return text
    this.log('error', 'the relay checkpoint is not a stream id; restarting from the stream tail', {
      key: this.lastreadKey,
      value: text.slice(0, 64),
    })
    this.lastError = 'checkpoint_invalid'
    return ONESHOT_RELAY_TAIL_ID
  }

  /**
   * Relay one event, or say why it does not qualify.
   *
   * Args:
   *   event: One parsed results entry.
   *
   * Returns:
   *   The outcome. A non-terminal status, an absent or unknown requester, a missing job id and an
   *   already-relayed (id, status) are skips; a send that stays failed after `maxAttempts` tries is
   *   `failed`, and it never stops the batch.
   */
  private async deliver(event: OneShotRelayEvent): Promise<OneShotRelayOutcome> {
    if (!isTerminalJobStatus(event.fields.status)) return 'skipped_non_terminal'
    const jobId = (event.fields.id ?? '').trim()
    if (!jobId) {
      this.log('warn', 'a terminal oneshot event carries no job id; skipped', { entry: event.entryId })
      this.skippedCount += 1
      return 'skipped_missing_job_id'
    }
    const requester = (event.fields.requester ?? '').trim()
    if (!requester) {
      this.skippedCount += 1
      return 'skipped_no_requester'
    }
    if (!(await this.isKnownAgent(requester))) {
      this.log('warn', 'a terminal oneshot event names an unknown requester; skipped', { job: jobId, requester })
      this.skippedCount += 1
      return 'skipped_unknown_requester'
    }
    const member = relayDedupeMember(jobId, event.fields.status)
    if (await this.alreadySent(member)) {
      this.skippedCount += 1
      return 'skipped_already_sent'
    }
    const body = JSON.stringify(buildOneShotTerminalMessage(event, await this.readRepo(jobId)))
    if (await this.publish(requester, body, jobId)) {
      this.sentCount += 1
      this.lastSendAt = this.now()
      await this.markSent(member)
      return 'sent'
    }
    this.failedCount += 1
    this.log('error', 'a terminal oneshot event could not be relayed; dropped after the bounded retries', {
      job: jobId,
      requester,
      attempts: this.maxAttempts,
    })
    return 'failed'
  }

  /**
   * Deliver one event, converting an unexpected fault into a `failed` outcome.
   *
   * Args:
   *   event: One parsed results entry.
   *
   * Returns:
   *   The outcome of {@link deliver}, or `failed` when it threw. One malformed event can therefore
   *   never stop the batch or hold the checkpoint.
   */
  private async deliverSafely(event: OneShotRelayEvent): Promise<OneShotRelayOutcome> {
    try {
      return await this.deliver(event)
    } catch (e) {
      this.logError('a terminal oneshot event could not be processed; skipped', e, { entry: event.entryId })
      this.failedCount += 1
      return 'failed'
    }
  }

  /** Publish one message, retrying a failure up to `maxAttempts` times with a bounded backoff. */
  private async publish(requester: string, body: string, jobId: string): Promise<boolean> {
    for (let attempt = 1; attempt <= this.maxAttempts; attempt++) {
      try {
        await this.send({ to: requester, type: ONESHOT_RELAY_MESSAGE_TYPE, body })
        return true
      } catch (e) {
        this.lastError = e instanceof Error ? e.message : String(e)
        if (attempt >= this.maxAttempts) return false
        this.log('warn', 'the oneshot relay send failed; retrying', {
          job: jobId,
          requester,
          attempt,
          error: this.lastError,
        })
        await this.sleep(this.retryBaseMs * 2 ** (attempt - 1))
      }
    }
    return false
  }

  /** True when the requester resolves to a known A2A agent id. A failed lookup fails closed. */
  private async isKnownAgent(requester: string): Promise<boolean> {
    try {
      return (await this.knownAgents()).has(requester)
    } catch (e) {
      this.logError('the relay could not resolve the known A2A agents', e)
      return false
    }
  }

  /** True when this (job id, status) was relayed before. An unreadable set is treated as unseen. */
  private async alreadySent(member: string): Promise<boolean> {
    try {
      return Number(await this.redis.send('SISMEMBER', [this.sentKey, member])) > 0
    } catch (e) {
      this.logError('the relay could not read its dedupe set', e, { member })
      return false
    }
  }

  /** Record the relayed (job id, status) and keep the set bounded by its TTL. */
  private async markSent(member: string): Promise<void> {
    try {
      await this.redis.send('SADD', [this.sentKey, member])
      await this.redis.send('EXPIRE', [this.sentKey, String(this.sentTtlSec)])
    } catch (e) {
      // The checkpoint has already advanced, so a lost dedupe write costs a re-notify at worst on
      // a later replay from an older checkpoint; the event itself reached its requester.
      this.logError('the relay could not record its dedupe member', e, { member })
    }
  }

  /** The job's repo, which the results event does not carry. Empty when the hash is gone. */
  private async readRepo(jobId: string): Promise<string> {
    try {
      const raw = await this.redis.send('HGET', [`${this.prefix}job:${jobId}`, 'repo'])
      return raw == null ? '' : String(raw)
    } catch (e) {
      this.logError('the relay could not read the job repo', e, { job: jobId })
      return ''
    }
  }

  /** Record a failed pass and report it, without throwing at the loop. */
  private fail(run: OneShotRelayRun, error: OneShotRelayRunError, e: unknown): OneShotRelayRun {
    this.logError(`the oneshot relay pass failed: ${error}`, e, { from: run.from })
    run.error = error
    return run
  }

  private logError(message: string, e: unknown, fields: Record<string, unknown> = {}): void {
    const error = e instanceof Error ? e.message : String(e)
    this.lastError = error
    this.log('error', message, { ...fields, error })
  }
}

/** Bounds the relay's env-configured tunables accept. */
export const ONESHOT_RELAY_ENV = {
  enabled: 'A2A_PORTAL_ONESHOT_A2A_RELAY_ENABLED',
  batch: 'A2A_PORTAL_ONESHOT_A2A_RELAY_BATCH',
  pollMs: 'A2A_PORTAL_ONESHOT_A2A_RELAY_POLL_MS',
  maxAttempts: 'A2A_PORTAL_ONESHOT_A2A_RELAY_MAX_ATTEMPTS',
  retryBaseMs: 'A2A_PORTAL_ONESHOT_A2A_RELAY_RETRY_BASE_MS',
} as const

/**
 * The relay's settings from the portal's env, with the defaults above standing in for blanks.
 *
 * Args:
 *   env: The environment to read; defaults to `process.env`.
 *
 * Returns:
 *   `{enabled, batch, pollMs, maxAttempts, retryBaseMs}`. The relay is opt-in and needs the
 *   queue's own Redis URL, so a portal with no `PORTAL_ONESHOT_REDIS_URL` simply cannot run it.
 *   `enabled=0|false|off` turns it off at boot.
 */
export function oneShotRelaySettings(env: Record<string, string | undefined> = process.env): {
  enabled: boolean
  batch: number
  pollMs: number
  maxAttempts: number
  retryBaseMs: number
} {
  const on = ['1', 'true', 'on', 'yes']
  const flag = (env[ONESHOT_RELAY_ENV.enabled] ?? '').trim().toLowerCase()
  return {
    enabled: on.includes(flag),
    batch: clampInt(env[ONESHOT_RELAY_ENV.batch], DEFAULT_ONESHOT_RELAY_BATCH, 1, MAX_ONESHOT_RELAY_BATCH),
    pollMs: clampInt(env[ONESHOT_RELAY_ENV.pollMs], DEFAULT_ONESHOT_RELAY_POLL_MS, 1, MAX_ONESHOT_RELAY_POLL_MS),
    maxAttempts: clampInt(env[ONESHOT_RELAY_ENV.maxAttempts], DEFAULT_ONESHOT_RELAY_MAX_ATTEMPTS, 1, MAX_ONESHOT_RELAY_MAX_ATTEMPTS),
    retryBaseMs: clampInt(env[ONESHOT_RELAY_ENV.retryBaseMs], DEFAULT_ONESHOT_RELAY_RETRY_BASE_MS, 0, MAX_ONESHOT_RELAY_RETRY_BASE_MS),
  }
}
