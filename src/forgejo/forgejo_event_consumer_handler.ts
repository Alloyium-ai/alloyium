/**
 * One FORGEJO_EVENTS message of the Forgejo event consumer: input trust, the review trigger rule,
 * the Forgejo state read, the intake write and the delivery outcome. No bus, Redis or HTTP client
 * here; each one is injected.
 *
 * Order (each step decides before the next one runs):
 * 1. Decode. A payload that is not a forgejo.event.v1 JSON object is terminated.
 * 2. Trust (`forgejo_event_trust.ts`): a trusted bridge key verifies the signature, and the
 *    subject equals the subject of the body's repository, PR and event type. A failure is acked,
 *    counted and logged once; it never queues a job.
 * 3. The trigger rule on the payload (`forgejo_review_trigger.ts`).
 * 4. The PR (and, for an approval, the review) read from Forgejo (`forgejo_review_state.ts`).
 * 5. The intake write.
 *
 * Delivery (JetStream explicit ack):
 * - `ack`: the event was handled (its one review job is queued or was already queued), skipped or
 *   not trusted.
 * - `nak` with a delay: the Forgejo read or the intake write failed. The message is NOT acked, so
 *   JetStream delivers it again after the backoff; a job that was queued already is recorded and is
 *   not asked for twice.
 * - `term`: the payload is unusable, or the deliveries are spent. JetStream delivers it no more;
 *   the log line names the reason.
 */
import { decodeEnvelope, prEventOf, reviewTarget, triggerSkip, APPROVED_EVENT_TYPE, type PrEvent, type TriggerScope } from './forgejo_review_trigger.ts'
import { freshSkip, type ForgejoReader } from './forgejo_review_state.ts'
import { prEventSubject, signatureProblem, type Signers } from './forgejo_event_trust.ts'
import type { ReviewIntake } from '../review/oneshot_review_intake.ts'

/** What to tell JetStream about one message. */
export type Outcome =
  | { action: 'ack', code: string }
  | { action: 'nak', code: string, delayMs: number }
  | { action: 'term', code: string }

export type LogFn = (level: 'debug' | 'info' | 'warn' | 'error', event: string, fields?: Record<string, unknown>) => void

/** The settings one message is handled with (the revision in force at that moment). */
export type HandlerSettings = {
  scope: TriggerScope
  subjectPrefix: string
  requester: string
  /** The queue endpoint pool of the review jobs. */
  endpoint: string
  recordTtlDays: number
  maxDeliver: number
  retry: { baseSeconds: number, maxSeconds: number }
}

/** The clients one message is handled with. */
export type HandlerDeps = {
  intake: ReviewIntake
  forgejo: ForgejoReader
  signers: () => Promise<Signers>
  log: LogFn
  /** Counts one refused message by reason code and returns the new total. */
  count: (code: string) => number
}

/** One message: its subject and its payload. */
export type EventMessage = { subject: string, data: Uint8Array }

/** Milliseconds in one second: a unit conversion. */
const MS_PER_SECOND = 1_000
/** Highest doubling step of the backoff; it keeps 2**n finite, the max_seconds bound caps the delay. */
const MAX_BACKOFF_DOUBLINGS = 30

/**
 * The delay before delivery `delivered + 1`: base seconds doubling per delivery, at most max seconds.
 */
export function backoffMs(retry: HandlerSettings['retry'], delivered: number): number {
  const doublings = Math.max(0, Math.min(MAX_BACKOFF_DOUBLINGS, delivered - 1))
  return Math.min(retry.maxSeconds, retry.baseSeconds * 2 ** doublings) * MS_PER_SECOND
}

/** A message counter for `HandlerDeps.count`. */
export function makeCounter(): (code: string) => number {
  const counts = new Map<string, number>()
  return (code) => {
    const next = (counts.get(code) ?? 0) + 1
    counts.set(code, next)
    return next
  }
}

/** Why a message is not trusted, or null. Never throws. */
async function trustProblem(message: EventMessage, envelope: Record<string, unknown>, settings: HandlerSettings, deps: HandlerDeps): Promise<string | null> {
  const problem = await signatureProblem(envelope, await deps.signers())
  if (problem !== null) return problem
  const parsed = prEventOf(envelope)
  if ('code' in parsed) return null
  const { repo, pr, eventType } = parsed.event
  return message.subject === prEventSubject(settings.subjectPrefix, repo, pr, eventType) ? null : 'subject_mismatch'
}

/**
 * Handle one message.
 *
 * Args:
 *   message: The message subject and payload.
 *   delivered: The JetStream delivery count of this message (1 on the first delivery).
 *   settings: The settings revision in force.
 *   deps: The intake writer, the Forgejo reader, the trusted keys, the log and the counter.
 *
 * Returns:
 *   The outcome for JetStream.
 */
export async function handleEvent(message: EventMessage, delivered: number, settings: HandlerSettings, deps: HandlerDeps): Promise<Outcome> {
  const decoded = decodeEnvelope(message.data)
  if ('code' in decoded) {
    deps.log('warn', 'event_unusable', { code: decoded.code, subject: message.subject })
    return { action: 'term', code: decoded.code }
  }
  const untrusted = await trustProblem(message, decoded.envelope, settings, deps)
  if (untrusted !== null) {
    deps.log('warn', 'event_untrusted', { code: untrusted, subject: message.subject, count: deps.count(untrusted) })
    return { action: 'ack', code: untrusted }
  }
  const parsed = prEventOf(decoded.envelope)
  if ('code' in parsed) {
    if (parsed.code === 'event_type_ignored') return { action: 'ack', code: parsed.code }
    deps.log('warn', 'event_unusable', { code: parsed.code, subject: message.subject })
    return { action: 'term', code: parsed.code }
  }
  const event = parsed.event
  const skip = triggerSkip(event, settings.scope)
  if (skip !== null) return skipped(skip, event, deps.log)
  try {
    const confirmed = await confirmWithForgejo(event, settings.scope, deps.forgejo)
    if ('skip' in confirmed) return skipped(confirmed.skip, event, deps.log)
    const work = reviewTarget(event, confirmed.base)
    const result = await deps.intake.submit(work, { requester: settings.requester, endpoint: settings.endpoint }, settings.recordTtlDays, event.id)
    const fields = { repo: work.repo, pr: work.pr, head: work.head, role: work.role, task: work.task, event_id: event.id }
    if (result.outcome === 'queued') deps.log('info', 'review_queued', { ...fields, intake_id: result.entry })
    else deps.log('debug', 'review_exists', fields)
    return { action: 'ack', code: 'handled' }
  } catch (err) {
    return failed(err, event, delivered, settings, deps.log)
  }
}

/**
 * Read the PR (and the review of an approval) and return the freshly read PR base when they
 * confirm the event, or the reason they do not. The queued spec takes the base from here, not from
 * the event payload: the PR may be rebased to another pattern-matching base between event
 * emission and this read, and `freshSkip` validates exactly this base.
 */
async function confirmWithForgejo(event: PrEvent, scope: TriggerScope, forgejo: ForgejoReader): Promise<{ skip: string } | { base: string }> {
  const pull = await forgejo.pull(event.repo, event.pr)
  const invalid = freshSkip(event, pull, undefined, scope)
  if (invalid !== null) return { skip: invalid }
  const audit = event.eventType === APPROVED_EVENT_TYPE
  const login = audit ? scope.securityAuditorLogin : scope.codeReviewerLogin
  const [review, reviews] = await Promise.all([
    audit ? forgejo.review(event.repo, event.pr, event.review!.id!) : undefined,
    login ? forgejo.listReviews(event.repo, event.pr) : [],
  ])
  const skip = freshSkip(event, pull, review, scope)
  if (skip !== null) return { skip }
  const completed = reviews.some((prior) => prior.login === login && prior.commitId === event.head
    && prior.stale === false && prior.dismissed === false
    && (prior.state === 'APPROVED' || prior.state === 'REQUEST_CHANGES' || prior.state === 'COMMENT'))
  return completed ? { skip: 'already_reviewed' } : { base: pull!.base! }
}

function skipped(code: string, event: PrEvent, log: LogFn): Outcome {
  log('debug', 'event_skipped', { code, repo: event.repo, pr: event.pr, event_type: event.eventType, event_id: event.id })
  return { action: 'ack', code }
}

function failed(err: unknown, event: PrEvent, delivered: number, settings: HandlerSettings, log: LogFn): Outcome {
  const where = { repo: event.repo, pr: event.pr, event_id: event.id, delivered, error: String((err as Error)?.message ?? err) }
  if (delivered < settings.maxDeliver) {
    const delayMs = backoffMs(settings.retry, delivered)
    log('warn', 'event_handling_failed', { ...where, retry_in_ms: delayMs })
    return { action: 'nak', code: 'event_handling_failed', delayMs }
  }
  log('error', 'event_handling_abandoned', { ...where, max_deliver: settings.maxDeliver })
  return { action: 'term', code: 'deliveries_spent' }
}
