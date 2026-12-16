/**
 * The PR and review state read from Forgejo when an event is handled.
 *
 * An event payload is a hint only: it can be delayed, delivered again or out of order. Before a
 * review job is queued, the consumer reads the PR (`GET /api/v1/repos/{owner}/{repo}/pulls/{n}`)
 * and, for an approval, the review (`GET .../pulls/{n}/reviews/{id}`). The job is queued only when
 * the PR head still equals the event head and, for an approval, the review is APPROVED, not
 * dismissed, not stale, by the code-reviewer login, at that head.
 *
 * Credential: a read-only Forgejo token in a file (a Kubernetes Secret from Agent Vault through an
 * ExternalSecret). The file is read on each request, so a rotated token applies at once; the token
 * is never logged.
 */
import { readFileSync } from 'node:fs'
import { globMatch, isBranch, verdictStateOf, type PrEvent, type TriggerScope } from './forgejo_review_trigger.ts'

/** The review state of an approval that completes the code review (Forgejo API value). */
export const APPROVED_STATE = 'APPROVED'
/** The review state of a submitted changes-requested verdict (Forgejo API value). */
export const REQUEST_CHANGES_STATE = 'REQUEST_CHANGES'
/** The PR state of an open PR (Forgejo API value). */
const OPEN_STATE = 'open'
/** HTTP status of a missing PR or review (protocol value). */
const NOT_FOUND = 404
const PAGE_LIMIT = 50
const MAX_PAGES = 20
const SHA_RE = /^[0-9a-f]{40}$/

/** The PR fields the rule reads. */
export type PullState = { state: string | null, draft: boolean | null, merged: boolean | null, head: string | null, base: string | null }
/** The review fields the rule reads. */
export type ReviewState = { state: string | null, login: string | null, commitId: string | null, stale: boolean | null, dismissed: boolean | null }

/** Reads PR and review state; `null` is a 404. Raises ForgejoReadError on any other failure. */
export type ForgejoReader = {
  pull(repo: string, pr: number): Promise<PullState | null>
  review(repo: string, pr: number, id: number): Promise<ReviewState | null>
  listReviews(repo: string, pr: number): Promise<ReviewState[]>
}

/** A Forgejo read that did not give an answer (network, timeout, status, token file). */
export class ForgejoReadError extends Error {
  constructor(readonly code: string) {
    super(`forgejo read failed: ${code}`)
    this.name = 'ForgejoReadError'
  }
}

/** The Forgejo settings in force (read on each request). */
export type ForgejoSettings = { url: string, tokenFile: string, timeoutMs: number }

function record(value: unknown): Record<string, unknown> {
  return value !== null && typeof value === 'object' && !Array.isArray(value) ? value as Record<string, unknown> : {}
}

const textOrNull = (value: unknown): string | null => (typeof value === 'string' ? value : null)
const boolOrNull = (value: unknown): boolean | null => (typeof value === 'boolean' ? value : null)
const shaOrNull = (value: unknown): string | null => (typeof value === 'string' && SHA_RE.test(value) ? value : null)

/** The rule fields of a Forgejo PR document. */
export function pullStateOf(body: unknown): PullState {
  const pull = record(body)
  return {
    state: textOrNull(pull.state),
    draft: boolOrNull(pull.draft),
    merged: boolOrNull(pull.merged),
    head: shaOrNull(record(pull.head).sha),
    base: textOrNull(record(pull.base).ref),
  }
}

/** The rule fields of a Forgejo review document. */
export function reviewStateOf(body: unknown): ReviewState {
  const review = record(body)
  return {
    state: textOrNull(review.state),
    login: textOrNull(record(review.user).login),
    commitId: shaOrNull(review.commit_id),
    stale: boolOrNull(review.stale),
    dismissed: boolOrNull(review.dismissed),
  }
}

function repoPath(repo: string, pr: number): string {
  const [owner, name] = repo.split('/')
  return `/api/v1/repos/${encodeURIComponent(owner)}/${encodeURIComponent(name)}/pulls/${pr}`
}

/** Construction values of the Forgejo reader. */
export type ForgejoReaderOptions = {
  settings: () => ForgejoSettings
  fetch?: typeof fetch
  readToken?: (path: string) => string
}

/** A reader over the Forgejo REST API with the token file of the settings in force. */
export function createForgejoReader(options: ForgejoReaderOptions): ForgejoReader {
  const fetchFn = options.fetch ?? fetch
  const readToken = options.readToken ?? ((path: string) => readFileSync(path, 'utf8'))
  const get = async (path: string, settings = options.settings(), signal = AbortSignal.timeout(settings.timeoutMs)) => {
    let token: string
    try {
      token = readToken(settings.tokenFile).trim()
    } catch {
      throw new ForgejoReadError('token_file_unreadable')
    }
    if (!token) throw new ForgejoReadError('token_file_empty')
    let response: Response
    try {
      response = await fetchFn(`${settings.url}${path}`, { headers: { Authorization: `token ${token}`, Accept: 'application/json' }, signal, redirect: 'error' })
    } catch (err) {
      throw new ForgejoReadError((err as Error)?.name === 'TimeoutError' ? 'timeout' : 'network')
    }
    if (response.status === NOT_FOUND) return null
    if (!response.ok) throw new ForgejoReadError(`http_${response.status}`)
    try {
      return { body: await response.json(), total: response.headers.get('x-total-count') }
    } catch {
      throw new ForgejoReadError('body_not_json')
    }
  }
  return {
    pull: async (repo, pr) => {
      const result = await get(repoPath(repo, pr))
      return result === null ? null : pullStateOf(result.body)
    },
    review: async (repo, pr, id) => {
      const result = await get(`${repoPath(repo, pr)}/reviews/${id}`)
      return result === null ? null : reviewStateOf(result.body)
    },
    listReviews: async (repo, pr) => {
      const settings = options.settings()
      const signal = AbortSignal.timeout(settings.timeoutMs)
      const reviews = new Map<number, ReviewState>()
      let total: number | undefined
      for (let page = 1; page <= MAX_PAGES; page++) {
        const result = await get(`${repoPath(repo, pr)}/reviews?page=${page}&limit=${PAGE_LIMIT}`, settings, signal)
        if (!result) throw new ForgejoReadError('http_404')
        if (!Array.isArray(result.body) || !result.total || !/^\d+$/.test(result.total)) throw new ForgejoReadError('bad_review_page')
        total ??= Number(result.total)
        if (total > PAGE_LIMIT * MAX_PAGES) throw new ForgejoReadError('too_many_pages')
        if (total !== Number(result.total) || result.body.length > PAGE_LIMIT) throw new ForgejoReadError('inconsistent_review_page')
        for (const item of result.body) {
          const id = record(item).id
          if (typeof id !== 'number' || !Number.isSafeInteger(id) || id <= 0 || reviews.has(id)) throw new ForgejoReadError('bad_review_id')
          reviews.set(id, reviewStateOf(item))
        }
        if (reviews.size === total) return [...reviews.values()]
        if (reviews.size > total || !result.body.length) throw new ForgejoReadError('inconsistent_review_page')
      }
      throw new ForgejoReadError('too_many_pages')
    },
  }
}

/**
 * Why the Forgejo state does not confirm the event, or null when it does.
 *
 * Args:
 *   event: The parsed event (it passed `triggerSkip`).
 *   pull: The PR read from Forgejo, or null (404).
 *   review: For an approval, the review read from Forgejo, or null (404); undefined otherwise.
 *   scope: The scope in force.
 */
export function freshSkip(event: PrEvent, pull: PullState | null, review: ReviewState | null | undefined, scope: TriggerScope): string | null {
  if (pull === null) return 'pr_not_found'
  if (pull.merged === null || pull.draft === null || pull.state === null || pull.head === null) return 'pr_fields_missing'
  if (pull.merged) return 'pr_merged'
  if (pull.state !== OPEN_STATE) return 'pr_closed'
  if (pull.draft) return 'pr_draft'
  if (pull.head !== event.head) return 'head_moved'
  if (!isBranch(pull.base) || !scope.basePatterns.some((pattern) => globMatch(pattern, pull.base as string))) return 'base_not_matched'
  if (review === undefined) return null
  if (review === null) return 'review_not_found'
  if (review.state !== APPROVED_STATE) return 'review_not_approved'
  if (review.dismissed !== false) return 'review_dismissed'
  if (review.stale !== false) return 'review_stale'
  if (review.login !== scope.codeReviewerLogin) return 'reviewer_not_code_reviewer'
  if (review.commitId !== pull.head) return 'review_not_at_head'
  return null
}

/**
 * Why the freshly read PR and review do not confirm a submitted verdict, or null when they do.
 *
 * The same confirmation as `freshSkip`, generalized to both verdict event types:
 * the review must carry the verdict state the event type stands for (APPROVED or
 * REQUEST_CHANGES), be by the configured code-reviewer login, not dismissed, not stale, at the
 * freshly read PR head. A non-verdict event type is refused with `event_type_ignored`.
 */
export function verdictFreshSkip(event: PrEvent, pull: PullState | null, review: ReviewState | null | undefined, scope: TriggerScope): string | null {
  const expected = verdictStateOf(event.eventType)
  if (expected === null) return 'event_type_ignored'
  if (pull === null) return 'pr_not_found'
  if (pull.merged === null || pull.draft === null || pull.state === null || pull.head === null) return 'pr_fields_missing'
  if (pull.merged) return 'pr_merged'
  if (pull.state !== OPEN_STATE) return 'pr_closed'
  if (pull.draft) return 'pr_draft'
  if (pull.head !== event.head) return 'head_moved'
  if (!isBranch(pull.base) || !scope.basePatterns.some((pattern) => globMatch(pattern, pull.base as string))) return 'base_not_matched'
  if (!review) return 'review_not_found'
  if (review.state !== expected) return expected === APPROVED_STATE ? 'review_not_approved' : 'review_not_changes_requested'
  if (review.dismissed !== false) return 'review_dismissed'
  if (review.stale !== false) return 'review_stale'
  if (!review.login || review.login !== event.review?.reviewer ||
      (review.login !== scope.codeReviewerLogin && review.login !== scope.securityAuditorLogin)) return 'reviewer_not_configured'
  if (review.commitId !== pull.head) return 'review_not_at_head'
  return null
}
