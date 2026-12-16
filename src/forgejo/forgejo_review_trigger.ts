/**
 * The review trigger rule of the Forgejo event consumer. Pure functions: no I/O.
 *
 * Rule, for an open, non-draft PR of a repository in scope (and not excluded) whose base matches a
 * served base pattern:
 * - `pr.opened`, `pr.reopened`, `pr.synchronized` or `pr.draft_changed` (a draft made ready) asks
 *   for ONE code-reviewer job at the PR head.
 * - `review.approved` by the configured code-reviewer login, with the review commit equal to the PR
 *   head, asks for ONE security-auditor job at that head: the audit runs only after the code review
 *   loop is complete. A dismissed or stale approval, an approval at an older head or an approval by
 *   another login asks for nothing.
 * Every other event is a skip with a fixed reason code. This rule reads the payload only; the
 * handler then confirms the PR and the review with Forgejo (`forgejo_review_state.ts`).
 *
 * Events come from forgejo-event-bridge on stream FORGEJO_EVENTS with schema forgejo.event.v1 and
 * subject `forgejo.v1.<owner>.<repo>.pr.<n>.<tail>`, where the tail is the PR action or
 * `review.approved` (`forgejo_event_envelope.ts`, `forgejoEventSubject`).
 */
import type { ReviewRole, ReviewWork } from '../review/oneshot_review_intake.ts'

/** Envelope schema (protocol name; equal to FORGEJO_EVENT_SCHEMA, pinned by a test). */
export const EVENT_SCHEMA = 'forgejo.event.v1'
/** Event types that ask for a code review at the PR head (protocol values of the bridge). */
export const CODE_REVIEW_EVENT_TYPES = ['pr.opened', 'pr.reopened', 'pr.synchronized', 'pr.draft_changed'] as const
/** The event type of a submitted approval (protocol value of the bridge). */
export const APPROVED_EVENT_TYPE = 'review.approved'
/** The event type of a submitted changes-requested verdict (protocol value of the bridge). */
export const CHANGES_REQUESTED_EVENT_TYPE = 'review.changes_requested'
/** Every event type the review consumer reads (the dispatch filter; unchanged by verdict delivery). */
export const TRIGGER_EVENT_TYPES = [...CODE_REVIEW_EVENT_TYPES, APPROVED_EVENT_TYPE] as const
/**
 * The two submitted verdict event types the verdict delivery consumes from the same signed feed
 *. This is a separate consumption from the dispatch filter above: the review
 * consumer's durable identity and filter subjects stay as they are.
 */
export const VERDICT_EVENT_TYPES = [APPROVED_EVENT_TYPE, CHANGES_REQUESTED_EVENT_TYPE] as const
/** Queue role names of the two review steps (one-shot queue contract). */
const CODE_REVIEWER: ReviewRole = 'code-reviewer'
const SECURITY_AUDITOR: ReviewRole = 'security-auditor'

const REPO_RE = /^[A-Za-z0-9][A-Za-z0-9_.-]{0,99}\/[A-Za-z0-9][A-Za-z0-9_.-]{0,99}$/
const SHA_RE = /^[0-9a-f]{40}$/
const BRANCH_RE = /^[A-Za-z0-9][A-Za-z0-9._/-]*$/
/** Longest branch name the queue accepts (the router's `isBranch` bound). */
const BRANCH_MAX = 200
/** Ticket number of a head branch such as `feat/14432-router` (the router's rule). */
const TASK_BRANCH_RE = /^[a-z][a-z0-9]*\/([0-9]{1,10})-/
/** Longest event id kept for the log and the record. */
const EVENT_ID_MAX = 64

/** The fields of a submitted review that the rule reads. */
export type ReviewFields = { id: number | null, reviewer: string | null, commitId: string | null, dismissed: boolean | null, stale: boolean | null }

/** The fields of one PR or review event that the rule reads. */
export type PrEvent = {
  id: string
  eventType: string
  repo: string
  pr: number
  head: string | null
  headRef: string | null
  base: string | null
  state: string | null
  draft: boolean | null
  merged: boolean | null
  review: ReviewFields | null
}

/**
 * The scope of one consumer: repository patterns, excluded repository patterns and base patterns
 * (`*` matches any run of characters), and the Forgejo login whose approval completes the code
 * review loop.
 */
export type TriggerScope = {
  repos: readonly string[]
  excludeRepos: readonly string[]
  basePatterns: readonly string[]
  codeReviewerLogin: string
  securityAuditorLogin?: string
}

/** The subject tail of an event type after `pr.<n>.`: `pr.opened` -> `opened`, `review.approved` stays. */
export function subjectTail(eventType: string): string {
  return eventType.startsWith('pr.') ? eventType.slice('pr.'.length) : eventType
}

/** True when the event type is one of the two submitted verdicts. */
export function isVerdictEventType(eventType: string): boolean {
  return (VERDICT_EVENT_TYPES as readonly string[]).includes(eventType)
}

/**
 * The native review verdict state a verdict event type stands for (Forgejo API values).
 * `review.approved` -> APPROVED, `review.changes_requested` -> REQUEST_CHANGES; otherwise null.
 */
export function verdictStateOf(eventType: string): 'APPROVED' | 'REQUEST_CHANGES' | null {
  if (eventType === APPROVED_EVENT_TYPE) return 'APPROVED'
  if (eventType === CHANGES_REQUESTED_EVENT_TYPE) return 'REQUEST_CHANGES'
  return null
}

/** A git branch name the queue accepts (the router's `isBranch`). */
export function isBranch(value: unknown): value is string {
  return typeof value === 'string' && value.length <= BRANCH_MAX && BRANCH_RE.test(value)
    && !value.includes('..') && !value.includes('//') && !value.includes('@{')
    && !value.endsWith('/') && !value.endsWith('.')
    && !value.split('/').some((part) => part.startsWith('.') || part.endsWith('.lock'))
}

/** The ticket number of a head branch such as `feat/14432-router`, or null. */
export function taskFromBranch(ref: unknown): string | null {
  if (!isBranch(ref)) return null
  return TASK_BRANCH_RE.exec(ref)?.[1] ?? null
}

/** True when `value` matches the pattern; `*` matches any run of characters, nothing else is special. */
export function globMatch(pattern: string, value: string): boolean {
  const escaped = pattern.split('*').map((part) => part.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')).join('.*')
  return new RegExp(`^${escaped}$`).test(value)
}

function asRecord(value: unknown): Record<string, unknown> {
  return value !== null && typeof value === 'object' && !Array.isArray(value) ? value as Record<string, unknown> : {}
}

const textOrNull = (value: unknown): string | null => (typeof value === 'string' ? value : null)
const boolOrNull = (value: unknown): boolean | null => (typeof value === 'boolean' ? value : null)

/**
 * Decode one payload into an envelope object.
 *
 * Returns:
 *   `{envelope}`, or `{code}`: `event_not_json` or `event_schema_unknown`.
 */
export function decodeEnvelope(data: Uint8Array): { envelope: Record<string, unknown> } | { code: string } {
  let body: unknown
  try {
    body = JSON.parse(new TextDecoder().decode(data))
  } catch {
    return { code: 'event_not_json' }
  }
  const envelope = asRecord(body)
  return envelope.schema === EVENT_SCHEMA ? { envelope } : { code: 'event_schema_unknown' }
}

/**
 * Parse one event payload.
 *
 * Returns:
 *   `{event}` for an event type the consumer reads, or `{code}`: `event_not_json`,
 *   `event_schema_unknown`, `event_type_ignored` or `event_fields_invalid`.
 */
export function parsePrEvent(data: Uint8Array): { event: PrEvent } | { code: string } {
  const decoded = decodeEnvelope(data)
  return 'code' in decoded ? decoded : prEventOf(decoded.envelope)
}

/**
 * The event of a decoded envelope for one set of accepted event types, or `{code}`:
 * `event_type_ignored` or `event_fields_invalid`. The review fields are parsed only for the
 * event types in `reviewTypes`.
 */
function eventOf(envelope: Record<string, unknown>, accepted: readonly string[], reviewTypes: readonly string[]): { event: PrEvent } | { code: string } {
  const eventType = textOrNull(envelope.event_type) ?? ''
  if (!accepted.includes(eventType)) return { code: 'event_type_ignored' }
  const pr = asRecord(envelope.pr)
  const repo = asRecord(envelope.repo).full_name
  if (typeof repo !== 'string' || !REPO_RE.test(repo) || !Number.isSafeInteger(pr.number) || (pr.number as number) < 1) {
    return { code: 'event_fields_invalid' }
  }
  return {
    event: {
      id: (textOrNull(envelope.event_id) ?? '').slice(0, EVENT_ID_MAX),
      eventType,
      repo,
      pr: pr.number as number,
      head: typeof pr.head_sha === 'string' && SHA_RE.test(pr.head_sha) ? pr.head_sha : null,
      headRef: textOrNull(pr.head_ref),
      base: textOrNull(pr.base_ref),
      state: textOrNull(pr.state),
      draft: boolOrNull(pr.draft),
      merged: boolOrNull(pr.merged),
      review: reviewTypes.includes(eventType) ? reviewFields(envelope.review) : null,
    },
  }
}

/** The PR event of a decoded envelope, or `{code}`: `event_type_ignored` or `event_fields_invalid`. */
export function prEventOf(envelope: Record<string, unknown>): { event: PrEvent } | { code: string } {
  return eventOf(envelope, TRIGGER_EVENT_TYPES, [APPROVED_EVENT_TYPE])
}

/**
 * The verdict event of a decoded envelope (the two submitted verdict types), or `{code}`:
 * `event_type_ignored` or `event_fields_invalid`. Isolated from `prEventOf`: the review consumer's
 * parse keeps ignoring verdicts it does not dispatch.
 */
export function verdictEventOf(envelope: Record<string, unknown>): { event: PrEvent } | { code: string } {
  return eventOf(envelope, VERDICT_EVENT_TYPES, VERDICT_EVENT_TYPES)
}

/** Parse one payload into a verdict event: `event_not_json`, `event_schema_unknown`, `event_type_ignored` or `event_fields_invalid`. */
export function parseVerdictEvent(data: Uint8Array): { event: PrEvent } | { code: string } {
  const decoded = decodeEnvelope(data)
  return 'code' in decoded ? decoded : verdictEventOf(decoded.envelope)
}

function reviewFields(value: unknown): ReviewFields {
  const review = asRecord(value)
  return {
    id: Number.isSafeInteger(review.id) && (review.id as number) > 0 ? review.id as number : null,
    reviewer: textOrNull(review.reviewer),
    commitId: textOrNull(review.commit_id),
    dismissed: boolOrNull(review.dismissed),
    stale: boolOrNull(review.stale),
  }
}

/**
 * Why an event asks for no review, or null when it asks for one.
 *
 * Args:
 *   event: The parsed PR event.
 *   scope: The repositories and base patterns the consumer serves.
 *
 * Returns:
 *   A skip reason code, or null.
 */
export function triggerSkip(event: PrEvent, scope: TriggerScope): string | null {
  if (!(TRIGGER_EVENT_TYPES as readonly string[]).includes(event.eventType)) return 'event_type_ignored'
  if (!scope.repos.some((pattern) => globMatch(pattern, event.repo))) return 'repo_not_configured'
  if (scope.excludeRepos.some((pattern) => globMatch(pattern, event.repo))) return 'repo_excluded'
  if (!isBranch(event.base) || !scope.basePatterns.some((pattern) => globMatch(pattern, event.base as string))) return 'base_not_matched'
  if (event.merged === null || event.draft === null || event.state === null) return 'pr_fields_missing'
  if (event.merged) return 'pr_merged'
  if (event.state !== 'open') return 'pr_closed'
  if (event.draft) return 'pr_draft'
  if (event.head === null) return 'head_invalid'
  return event.eventType === APPROVED_EVENT_TYPE ? approvalSkip(event, scope) : null
}

/** Why an approval does not complete the code review loop at the PR head, or null. */
function approvalSkip(event: PrEvent, scope: TriggerScope): string | null {
  const review = event.review
  if (review === null || review.id === null || review.reviewer === null || review.dismissed === null || review.stale === null) return 'review_fields_missing'
  if (review.reviewer !== scope.codeReviewerLogin) return 'reviewer_not_code_reviewer'
  if (review.dismissed) return 'review_dismissed'
  if (review.stale) return 'review_stale'
  if (review.commitId !== event.head) return 'review_not_at_head'
  return null
}

/**
 * The one review target of an event that passed `triggerSkip`: the code-reviewer for a PR event,
 * the security-auditor for the code-reviewer's approval at the head. `base` is the PR base as
 * freshly read from Forgejo (`freshSkip` validated it): the event payload's base is only a hint,
 * the PR may be rebased to another pattern-matching base between event emission and this read.
 */
export function reviewTarget(event: PrEvent, base: string): ReviewWork {
  const role = event.eventType === APPROVED_EVENT_TYPE ? SECURITY_AUDITOR : CODE_REVIEWER
  return { repo: event.repo, pr: event.pr, head: event.head as string, base, role, task: taskFromBranch(event.headRef) }
}
