/**
 * One review job through the one-shot dispatcher's intake stream.
 *
 * This is the producer side of the intake contract of example-team/example-agent
 * `lib/oneshot-review-intake.mjs` (tickets 14431, 14432). A producer writes one entry to the
 * stream `<prefix>intake` with one field, `spec`: the JSON of the fields of
 * `oneshot-queue add --kind review`. The dispatcher validates the spec like the CLI and queues
 * it, or writes a refusal to its result stream.
 *
 * The idempotency key is the queue's own key for the work, `review|repo|pr|head|role`, so one
 * head of one PR gets one live job per role, whichever producer asks first. The dispatcher's
 * claim ends when the job ends; the producers keep one shared record per key for
 * `recordTtlDays`, so a redelivered event, or the same event read by a second consumer (dev and
 * prod), does not queue a finished review again. The record key does not hold the requester.
 */
import { createHash } from 'node:crypto'

/** Roles of the review jobs of a PR head (protocol values of the one-shot launcher). */
export const REVIEW_ROLES = ['code-reviewer', 'security-auditor'] as const
export type ReviewRole = (typeof REVIEW_ROLES)[number]

/** Seconds in one day: a unit conversion, not a tunable. */
const DAY_SECONDS = 86_400
/** Hex characters of a record slot: a storage identity width, the router's own width. */
const SLOT_HEX_CHARS = 32
/** The intake stream name under the queue prefix (protocol name of the dispatcher). */
const INTAKE_STREAM = 'intake'
/** Prefix shape the dispatcher accepts: `oneshot:` ... `:`. */
const PREFIX_RE = /^oneshot:([A-Za-z0-9_-]+:)*$/

/** One review job target: a role at one head of one PR. */
export type ReviewWork = {
  repo: string
  pr: number
  head: string
  base: string
  role: ReviewRole
  /** Ticket number from the head branch, or null. */
  task: string | null
}

/** The intake spec of one review job, in the field order of the contract. */
export type ReviewJobSpec = {
  kind: 'review'
  role: ReviewRole
  repo: string
  pr: string
  head: string
  base: string
  task?: string
  endpoint: string
  requester: string
  idempotency_key: string
}

/** Who asks for a review job: the producer id and the endpoint pool its jobs run on. */
export type Producer = {
  /** The producer id that rides on the job and its result event. */
  requester: string
  /** The queue endpoint pool, for example `east,west` (the dispatcher's `--endpoint` value). */
  endpoint: string
}

/** One Redis command: name and string arguments. Bun's `RedisClient.send` has this shape. */
export type RedisCall = (command: string, args: string[]) => Promise<unknown>

/**
 * The queue's canonical idempotency key of a review: `review|repo|pr|head|role`.
 *
 * Args:
 *   work: The review target.
 *
 * Returns:
 *   The key string the dispatcher dedupes on.
 */
export function reviewIdempotencyKey(work: Pick<ReviewWork, 'repo' | 'pr' | 'head' | 'role'>): string {
  return ['review', work.repo, String(work.pr), work.head, work.role].join('|')
}

/**
 * The intake spec of one review job.
 *
 * The endpoint pool is the producer's setting (the dispatcher accepts `endpoint` from any
 * producer, as for `oneshot-queue add --endpoint`). No priority: the dispatcher applies its
 * `queue.defaults`.
 *
 * Args:
 *   work: The review target.
 *   producer: The requester id and the endpoint pool.
 *
 * Returns:
 *   `{kind, role, repo, pr, head, base, task?, endpoint, requester, idempotency_key}`.
 */
export function reviewJobSpec(work: ReviewWork, producer: Producer): ReviewJobSpec {
  const spec: Omit<ReviewJobSpec, 'endpoint' | 'requester' | 'idempotency_key'> = {
    kind: 'review', role: work.role, repo: work.repo, pr: String(work.pr), head: work.head, base: work.base,
  }
  if (work.task) spec.task = work.task
  return { ...spec, endpoint: producer.endpoint, requester: producer.requester, idempotency_key: reviewIdempotencyKey(work) }
}

/** The record slot of one work key: a short stable hash (the key itself holds `|`). */
export function recordSlot(key: string): string {
  return createHash('sha256').update(key).digest('hex').slice(0, SLOT_HEX_CHARS)
}

/** Result of one submit: a new intake entry, or a target this producer already queued. */
export type SubmitResult = { outcome: 'queued', entry: string } | { outcome: 'duplicate' }

/** Construction values of a `ReviewIntake`. */
export type ReviewIntakeOptions = {
  call: RedisCall
  /** Queue key prefix, for example `oneshot:`. */
  prefix: string
  now?: () => number
}

/** Writes review jobs to the intake stream and keeps the producer's own record of each one. */
export class ReviewIntake {
  private readonly call: RedisCall
  private readonly prefix: string
  private readonly now: () => number

  constructor(options: ReviewIntakeOptions) {
    if (!PREFIX_RE.test(options.prefix)) throw new Error(`invalid queue prefix: ${options.prefix}`)
    this.call = options.call
    this.prefix = options.prefix
    this.now = options.now ?? Date.now
  }

  /** The record key of one target: one key for every requester. */
  recordKey(work: ReviewWork): string {
    return `${this.prefix}forgejo_event_consumer:requested:${recordSlot(reviewIdempotencyKey(work))}`
  }

  /** True when a producer already queued the target. */
  async requested(work: ReviewWork): Promise<boolean> {
    return Number(await this.call('EXISTS', [this.recordKey(work)])) === 1
  }

  /**
   * Queue one review job unless a producer already queued it, then record it.
   *
   * The entry goes first and the record second: a crash between them leaves no record, so a
   * redelivery asks again and the dispatcher's own key makes the second entry a duplicate.
   * A failed write throws and writes no record.
   *
   * Args:
   *   work: The review target.
   *   producer: The requester id (on the job spec and on the record, not in the record key) and
   *     the endpoint pool (on the job spec).
   *   recordTtlDays: Days the record lives.
   *   eventId: The source event id, kept on the record for the audit trail.
   */
  async submit(work: ReviewWork, producer: Producer, recordTtlDays: number, eventId = ''): Promise<SubmitResult> {
    if (await this.requested(work)) return { outcome: 'duplicate' }
    const spec = JSON.stringify(reviewJobSpec(work, producer))
    const entry = String(await this.call('XADD', [`${this.prefix}${INTAKE_STREAM}`, '*', 'spec', spec]))
    const record = JSON.stringify({ at: this.now(), intake_id: entry, event_id: eventId, requester: producer.requester })
    await this.call('SET', [this.recordKey(work), record, 'EX', String(recordTtlDays * DAY_SECONDS)])
    return { outcome: 'queued', entry }
  }
}
