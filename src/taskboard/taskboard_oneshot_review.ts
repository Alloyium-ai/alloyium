import type {ReviewBriefContent} from './taskboard_review_brief.ts'
// taskboard_oneshot_review.ts — taskboard review requests through the fleet one-shot queue.
//
// WHY: every review request went to a Codex-backed reviewer, and the Codex quota is spent until
// 2026-11-04. Dan, 2026-11-01: the pi-agent in the code-reviewer role has full approval authority.
//
// WHAT:
//   ROUTE    The signed config selects `review.route` (codex | oneshot), `review.authority`
//            (full | advisory) and `review.endpoint` per project and role. Lookup order:
//            project+role, project, then the dispatcher's own row. No code default: a missing or
//            invalid value is an alert, never a guess.
//   INTAKE   A frozen PR head goes to `oneshot:intake` as `kind=review`. The queue applies its own
//            output and timebox floors. Signed brief policy pins the assignment budgets. The queue posts
//            the review on Forgejo as the role identity (full authority).
//   RESULTS  A `done` result writes the verdict to the Taskboard review request with the role
//            credential and comments the ticket. A `head_moved` refusal re-freezes at the new head.
//            Every write is idempotent per result id, so a redelivered result changes nothing.
//
// Advisory authority fails closed here: the deployed queue posts every review it runs, so a
// non-counting review needs a per-job no-post option in the queue first.
import { createHash } from 'node:crypto'
import { CODEX_FLEET_DEFAULTS_SURFACE } from '../codex/codex_fleet_defaults.ts'
import { bindDirectRequester, resolveConfigEntry, type RuntimeConfigResolver } from '../runtime/runtime_config_plane.ts'
const validDispatchHttpDeadlineMs = (value: unknown): value is number => Number.isSafeInteger(value) && Number(value) > 0 && Number(value) <= 2147483647
import {
  ONESHOT_INTAKE_STREAM,
  ONESHOT_PROMPT_MAX_BYTES,
  ONESHOT_REQUESTER,
  configuredOneshotForgejoToken,
  isOneshotLocalEndpointList,
  type OneshotIntakeReceipt,
  type OneshotResultEvent,
} from './taskboard_oneshot_queue.ts'

/** Signed config keys. Invariant: the names the runtime config rows use. */
export const REVIEW_ROUTE_KEY = 'review.route'
export const REVIEW_AUTHORITY_KEY = 'review.authority'
export const REVIEW_ENDPOINT_KEY = 'review.endpoint'
export const REVIEW_ROUTES = ['codex', 'oneshot'] as const
export const REVIEW_AUTHORITIES = ['full', 'advisory'] as const
/** Roles the queue can run for `kind=review`. Invariant: the queue's KIND_ROLES.review. */
export const ONESHOT_REVIEW_ROLES = ['code-reviewer', 'security-auditor'] as const
/** The queue's review verdicts. Invariant: the result.json contract of the review launcher. */
export const ONESHOT_REVIEW_VERDICTS = ['APPROVE', 'REQUEST_CHANGES', 'COMMENT'] as const
/** Idempotency-key prefix of review intakes; build keys start with `taskboard:`. */
export const ONESHOT_REVIEW_KEY_PREFIX = 'taskboard-review:'
/** Ledger namespace of review intakes. Invariant: separate from the build receipts. */
export const ONESHOT_REVIEW_RECEIPT_PREFIX = 'oneshot:taskboard:review:v1:'
/** The queue's refusal code for a PR head that moved. Invariant: launcher refusal vocabulary. */
const HEAD_MOVED = 'head_moved'

export type ReviewRole = typeof ONESHOT_REVIEW_ROLES[number]
export type ReviewRouteDecision =
  | { route: 'codex'; revision: number }
  | { route: 'oneshot'; authority: 'full' | 'advisory'; endpoint: string; revision: number }
  | { route: 'unknown'; reason: string }

const SHA_RE = /^(?:[a-f0-9]{40}|[a-f0-9]{64})$/
const SLUG_PART_RE = /^[A-Za-z0-9][A-Za-z0-9._-]{0,99}$/
const REF_RE = /^(?!.*\.\.)(?!\/)(?!.*\/\/)[A-Za-z0-9][A-Za-z0-9._/-]{0,199}$/

function sha256(value: string): string {
  return createHash('sha256').update(value).digest('hex')
}

/**
 * Read one review setting. The first exact row wins: project and role, then project, then the
 * dispatcher's own row. A wildcard row never counts.
 *
 * @returns The value, or undefined when no exact row exists.
 */
export function reviewSetting(snapshot: any, agentId: string, key: string, projectId: number, role: string): unknown {
  const requester = bindDirectRequester(agentId)
  for (const target of [`project:${projectId}:role:${role}`, `project:${projectId}`, `agent:${agentId}`]) {
    const found = resolveConfigEntry(snapshot, requester, key, target)
    if (!found.found) continue
    const row = snapshot.config.find((entry: any) => entry.entry_id === found.entry_id)
    if (row?.target_pattern === target && row?.subject_pattern === agentId) return found.value
  }
  return undefined
}

/**
 * Decide where one review request goes.
 *
 * @throws Error `review_route_config_unavailable` for a missing, stale or fallback projection
 *   (retryable: the event stays unacknowledged).
 */
export async function resolveReviewRoute(input: {
  resolver: Pick<RuntimeConfigResolver, 'readConfiguration'> | null
  agentId: string
  projectId: number | null
  role: string | null
}): Promise<ReviewRouteDecision> {
  const projection = await input.resolver?.readConfiguration(CODEX_FLEET_DEFAULTS_SURFACE)
  if (!projection?.ok || projection.telemetry.stale || projection.telemetry.fallback || projection.snapshot.migration.surfaces[CODEX_FLEET_DEFAULTS_SURFACE] !== 'store') throw new Error('review_route_config_unavailable')
  if (input.projectId == null || !Number.isSafeInteger(input.projectId) || input.projectId <= 0) return { route: 'unknown', reason: 'review_project_unknown' }
  if (!input.role) return { route: 'unknown', reason: 'review_role_unknown' }
  const read = (key: string) => reviewSetting(projection.snapshot, input.agentId, key, input.projectId!, input.role!)
  const route = read(REVIEW_ROUTE_KEY)
  if (!(REVIEW_ROUTES as readonly unknown[]).includes(route)) return { route: 'unknown', reason: route === undefined ? 'review_route_missing' : 'review_route_invalid' }
  const revision = projection.snapshot.revision
  if (route === 'codex') return { route: 'codex', revision }
  const authority = read(REVIEW_AUTHORITY_KEY)
  if (!(REVIEW_AUTHORITIES as readonly unknown[]).includes(authority)) return { route: 'unknown', reason: authority === undefined ? 'review_authority_missing' : 'review_authority_invalid' }
  const endpoint = read(REVIEW_ENDPOINT_KEY)
  if (typeof endpoint !== 'string' || !isOneshotLocalEndpointList(endpoint)) return { route: 'unknown', reason: endpoint === undefined ? 'review_endpoint_missing' : 'review_endpoint_invalid' }
  return { route: 'oneshot', authority: authority as 'full' | 'advisory', endpoint, revision }
}

export type ReviewKey = { taskId: number; requestId: number; role: ReviewRole; eventHash: string; head: string }

/** The queue idempotency key of one review intake: one per event and frozen head. */
export function reviewIntakeKey(key: ReviewKey): string {
  return `${ONESHOT_REVIEW_KEY_PREFIX}${key.taskId}:${key.requestId}:${key.role}:${key.eventHash}:${key.head}`
}

/** The event part of a review key: a short hash, so the key stays inside the queue field cap. */
export function reviewEventHash(eventId: string): string {
  return sha256(`taskboard-review-event:${eventId}`).slice(0, 32)
}

export function isOneshotReviewKey(value: string | null | undefined): boolean {
  return typeof value === 'string' && value.startsWith(ONESHOT_REVIEW_KEY_PREFIX)
}

/** Parse a review key; null for anything that is not exactly one. */
export function parseReviewIntakeKey(value: string | null | undefined): ReviewKey | null {
  if (!isOneshotReviewKey(value)) return null
  const match = /^([1-9][0-9]{0,14}):([1-9][0-9]{0,14}):([a-z-]+):([a-f0-9]{32}):([a-f0-9]{40}|[a-f0-9]{64})$/
    .exec(value!.slice(ONESHOT_REVIEW_KEY_PREFIX.length))
  if (!match || !(ONESHOT_REVIEW_ROLES as readonly string[]).includes(match[3]!)) return null
  return { taskId: Number(match[1]), requestId: Number(match[2]), role: match[3] as ReviewRole, eventHash: match[4]!, head: match[5]! }
}

export type OneshotReviewSpec = {
  kind: 'review'; role: ReviewRole; repo: string; pr: string; head: string; base: string
  endpoint: string; priority: number; prompt?: string; max_tokens?: number; timeout?: string; task: string; requester: typeof ONESHOT_REQUESTER; idempotency_key: string
}

/**
 * Build the base review job. The dispatcher assigns budgets from the signed brief policy.
 * The queue also enforces its output and timebox floors.
 *
 * @throws Error `oneshot_review_spec_invalid` for any field outside its grammar.
 */
export function buildOneshotReviewSpec(input: {
  key: ReviewKey; repo: string; pr: number; base: string; endpoint: string; priority: number
}): OneshotReviewSpec {
  const [owner, name, extra] = input.repo.split('/')
  if (extra !== undefined || !owner || !name || !SLUG_PART_RE.test(owner) || !SLUG_PART_RE.test(name)
    || !Number.isSafeInteger(input.pr) || input.pr <= 0 || !SHA_RE.test(input.key.head) || !REF_RE.test(input.base)
    || !isOneshotLocalEndpointList(input.endpoint) || !Number.isSafeInteger(input.priority) || input.priority < 0
    || !(ONESHOT_REVIEW_ROLES as readonly string[]).includes(input.key.role)) throw new Error('oneshot_review_spec_invalid')
  return {
    kind: 'review', role: input.key.role, repo: input.repo, pr: String(input.pr), head: input.key.head, base: input.base,
    endpoint: input.endpoint, priority: input.priority, task: String(input.key.taskId), requester: ONESHOT_REQUESTER,
    idempotency_key: reviewIntakeKey(input.key),
  }
}

export type PullRequestState = { ok: true; head: string; base: string; open: boolean; draft: boolean; headRef?: string; headRepo?: string } | { ok: false; error: string }

/** Read the PR head and base from Forgejo within the live HTTP deadline. */
export async function readPullRequestState(target: { repo: string; pr: number }, opts: {
  env?: Record<string, string | undefined>; fetchImpl?: typeof fetch; deadlineMs: number
}): Promise<PullRequestState> {
  if (!validDispatchHttpDeadlineMs(opts.deadlineMs)) return { ok: false, error: 'review_http_deadline_invalid' }
  const env = opts.env ?? process.env
  const base = env.FORGEJO_URL?.trim().replace(/\/+$/, '')
  if (!base) return { ok: false, error: 'review_forgejo_unconfigured' }
  const [owner, name, extra] = target.repo.split('/')
  if (extra !== undefined || !owner || !name || !SLUG_PART_RE.test(owner) || !SLUG_PART_RE.test(name)
    || !Number.isSafeInteger(target.pr) || target.pr <= 0) return { ok: false, error: 'review_pull_request_invalid' }
  const token = configuredOneshotForgejoToken(env)
  try {
    const response = await (opts.fetchImpl ?? fetch)(`${base}/api/v1/repos/${owner}/${name}/pulls/${target.pr}`, {
      headers: token ? { Authorization: `token ${token}` } : {}, signal: AbortSignal.timeout(opts.deadlineMs), redirect: 'error',
    })
    if (!response.ok) return { ok: false, error: 'review_pull_request_unavailable' }
    const pr = await response.json() as any
    const head = String(pr?.head?.sha ?? '').toLowerCase(), baseRef = String(pr?.base?.ref ?? '')
    if (pr?.base?.repo?.full_name !== target.repo || !SHA_RE.test(head) || !REF_RE.test(baseRef)) return { ok: false, error: 'review_pull_request_invalid' }
    return { ok: true, head, base: baseRef, open: pr.state === 'open', draft: pr.draft === true,
      ...(typeof pr.head.ref === 'string' ? { headRef: pr.head.ref } : {}),
      ...(typeof pr.head.repo?.full_name === 'string' ? { headRepo: pr.head.repo.full_name } : {}) }
  } catch {
    return { ok: false, error: 'review_pull_request_unavailable' }
  }
}

/** The review ledger: one active intake per review key, one receipt per event (RedisOneshotIntakeLedger). */
export type ReviewLedger = {
  submitAtomic(key: string, eventId: string, stream: string, spec: any): Promise<OneshotIntakeReceipt & { duplicate: boolean }>
  readRetained?(key: string, id: string): Promise<OneshotIntakeReceipt | null>
  readActive(key: string): Promise<OneshotIntakeReceipt | null>
  clear(key: string, expected?: string): Promise<boolean>
}

export type ReviewDispatchInput = {
  taskId: number; projectId?: number | null; requestId: number; role: string; eventId: string
  repo: string | null; pr: number | null; commitSha: string | null
  decision: Extract<ReviewRouteDecision, { route: 'oneshot' }>
}
/** Configuration and wiring faults need an operator action. Transport faults retain the result. */
const PERMANENT_REVIEW_ERRORS = new Set([
  'review_findings_limit_invalid','review_reader_config_invalid','review_reader_unavailable',
  'review_request_token_unavailable','review_native_reader_unavailable','review_native_context_unavailable','review_reader_response_too_large',
  'review_brief_context_unavailable','review_brief_binding_invalid','review_brief_head_moved',
  'review_brief_limits_invalid','review_brief_budget_invalid','review_brief_gates_invalid',
  'review_brief_ticket_invalid','review_brief_too_large',
  'release_policy_invalid','release_reviewers_invalid','release_repo_invalid','release_limits_invalid','ci_workflow_invalid',
])
function permanentReviewError(error: unknown): string | null {
  // Only known codes reach comments. Unknown errors can contain credential or response data.
  return error instanceof Error && PERMANENT_REVIEW_ERRORS.has(error.message) ? error.message : null
}

export type ReviewDispatchResult =
  | { ok: true; entryId: string; duplicate: boolean; head: string; refrozenFrom?: string; spec: OneshotReviewSpec }
  | { ok: false; error: string; retryable: boolean }

/**
 * Freeze the PR head and queue one review. A head that moved since the request is re-frozen at
 * the current head: the queue refuses a run whose head moved, and the review covers what can merge.
 */
export async function dispatchOneshotReview(input: ReviewDispatchInput, deps: {
  ledger: ReviewLedger
  readPullRequest(target: { repo: string; pr: number }): Promise<PullRequestState>
  priority: number
  brief?(input: ReviewDispatchInput, pr: Extract<PullRequestState, {ok: true}>): Promise<string | ReviewBriefContent>
  stream?: string
}): Promise<ReviewDispatchResult> {
  if (input.decision.authority !== 'full') return { ok: false, error: 'review_advisory_unsupported_by_queue', retryable: false }
  if (!(ONESHOT_REVIEW_ROLES as readonly string[]).includes(input.role)) return { ok: false, error: 'review_role_unsupported_by_queue', retryable: false }
  if (!input.repo || input.pr == null || !input.commitSha || !SHA_RE.test(input.commitSha)) {
    return { ok: false, error: 'review_binding_incomplete', retryable: false }
  }
  const pr = await deps.readPullRequest({ repo: input.repo, pr: input.pr })
  if (!pr.ok) return { ok: false, error: pr.error, retryable: pr.error === 'review_pull_request_unavailable' }
  if (!pr.open) return { ok: false, error: 'review_pull_request_closed', retryable: false }
  if (pr.head !== input.commitSha) return {ok: false, error: 'review_request_head_moved', retryable: false}
  const key: ReviewKey = { taskId: input.taskId, requestId: input.requestId, role: input.role as ReviewRole,
    eventHash: reviewEventHash(input.eventId), head: pr.head }
  let spec: OneshotReviewSpec
  try {
    spec = buildOneshotReviewSpec({ key, repo: input.repo, pr: input.pr, base: pr.base, endpoint: input.decision.endpoint, priority: deps.priority })
  } catch { return { ok: false, error: 'oneshot_review_spec_invalid', retryable: false } }
  if (deps.brief) {
    try {
      const brief = await deps.brief(input, pr)
      if (typeof brief === 'string') spec.prompt = brief
      else {
        const seconds = /^([1-9][0-9]*)s$/.exec(brief.timeout)
        if (!Number.isSafeInteger(brief.max_tokens) || brief.max_tokens < 65536 || !seconds
          || Number(seconds[1]) < 28800 || Number(seconds[1]) * 1000 > 2147483647) throw Error('review_brief_budget_invalid')
        spec.prompt = brief.prompt; spec.max_tokens = brief.max_tokens; spec.timeout = brief.timeout
      }
    }
    catch (error) {
      const invalid = permanentReviewError(error)
      return {ok: false, error: invalid ?? 'review_brief_unavailable', retryable: !invalid}
    }
    if (!spec.prompt || Buffer.byteLength(spec.prompt, 'utf8') > ONESHOT_PROMPT_MAX_BYTES) return {ok: false, error: 'review_brief_invalid', retryable: false}
  }
  let receipt: OneshotIntakeReceipt & { duplicate: boolean }
  try { receipt = await deps.ledger.submitAtomic(spec.idempotency_key, input.eventId, deps.stream ?? ONESHOT_INTAKE_STREAM, spec) }
  catch { return { ok: false, error: 'oneshot_review_intake_failed', retryable: true } }
  return { ok: true, entryId: receipt.id, duplicate: receipt.duplicate, head: pr.head, spec,
    ...(pr.head !== input.commitSha.toLowerCase() ? { refrozenFrom: input.commitSha } : {}) }
}

export type NativeReviewEvidence = {id: number; url: string; body: string}

export type ReviewWriteback = { action: string; reason?: string; verdict?: string }

/** One handled review result: whether to acknowledge it, and what happened. */
export type ReviewResultOutcome = { ack: boolean; outcome: 'verdict_recorded' | 'refrozen' | 'reported' | 'alerted' | 'retry'; detail: string }

/**
 * Handle one review result. Every write is idempotent: the Taskboard review readback, the comment
 * delivery id and the ledger key make a redelivered result change nothing.
 */
export async function handleOneshotReviewResult(event: OneshotResultEvent, deps: {
  verifyReview(key: ReviewKey, spec: OneshotReviewSpec, verdict: string | null): Promise<boolean | NativeReviewEvidence>
  submitReview(requestId: number, role: string, submission: { verdict: any; commit_sha: string; findings_md: string }): Promise<ReviewWriteback>
  postComment(taskId: number, agent: string, content: string, deliveryId: string): Promise<void>
  ledger: ReviewLedger
  readPullRequest(target: { repo: string; pr: number }): Promise<PullRequestState>
  stream?: string
  commentAgent: string
  log(message: string): void
}): Promise<ReviewResultOutcome> {
  const key = parseReviewIntakeKey(event.idempotency_key)
  if (!key) return { ack: true, outcome: 'alerted', detail: 'review_key_invalid' }
  const refuse = (detail: string): ReviewResultOutcome => ({ack:false,outcome:'retry',detail})
  if (!/^[0-9]+-[0-9]+$/.test(event.intake_entry_id ?? '')) return refuse('review_intake_missing')
  let receipt: OneshotIntakeReceipt | null
  try {
    receipt = await deps.ledger.readActive(reviewIntakeKey(key))
    if (!receipt) receipt = await deps.ledger.readRetained?.(reviewIntakeKey(key), event.intake_entry_id!) ?? null
  } catch { return refuse('review_intake_unreadable') }
  const spec = receipt?.spec as unknown as OneshotReviewSpec
  if (!receipt || receipt.id !== event.intake_entry_id || !spec || spec.kind !== 'review' || spec.role !== key.role
    || spec.task !== String(key.taskId) || spec.head !== key.head || spec.idempotency_key !== reviewIntakeKey(key)
    || !/^[A-Za-z0-9_.-]+\/[A-Za-z0-9_.-]+$/.test(spec.repo) || !/^[1-9][0-9]*$/.test(spec.pr)) return refuse('review_intake_mismatch')
  const status = String(event.status ?? '').trim().toLowerCase()
  const comment = (kind: string, text: string) => deps.postComment(key.taskId, deps.commentAgent, text,
    sha256(`oneshot-review-result:${JSON.stringify([event.id, status, kind])}`))
  const alert = async (reason: string, text: string): Promise<ReviewResultOutcome> => {
    deps.log(`review_route_alert task=${key.taskId} request=${key.requestId} role=${key.role} job=${event.id} reason=${reason}`)
    await comment(reason, `Review ${key.role} for request ${key.requestId} needs attention: ${text} (job ${event.id}).`)
    await releaseLedger(deps.ledger, event, key)
    return { ack: true, outcome: 'alerted', detail: reason }
  }
  const verificationFailure = (error: unknown, transient: string) => {
    const reason = permanentReviewError(error)
    return reason ? alert(reason, `verification requires a configuration or wiring repair: ${reason}`) : refuse(transient)
  }
  try {
    if (!await deps.verifyReview(key, spec, null)) return refuse('review_request_binding_invalid')
  } catch (error) {return verificationFailure(error, 'review_request_binding_unavailable')}
  if (status === 'done') {
    const verdict = String(event.verdict ?? '')
    if (!(ONESHOT_REVIEW_VERDICTS as readonly string[]).includes(verdict)) return alert('review_verdict_unknown', `unknown verdict ${JSON.stringify(verdict.slice(0, 40))}`)
    if (event.head !== key.head) return refuse('review_head_mismatch')
    let native: boolean | NativeReviewEvidence
    try {
      native = await deps.verifyReview(key, spec, verdict)
      if (!native) return refuse('review_native_binding_invalid')
    } catch (error) {return verificationFailure(error, 'review_native_binding_unavailable')}
    const evidence = typeof native === 'object' ? `\nNative review ${native.id}: ${native.url}\n\n${native.body}` : ''
    const written = await deps.submitReview(key.requestId, key.role, { verdict, commit_sha: key.head,
      findings_md: `One-shot ${key.role} review (job ${event.id}) at ${key.head}. The full review is on the Forgejo pull request.${evidence}` })
    if (written.action === 'failed') return { ack: false, outcome: 'retry', detail: `review_writeback_${written.reason ?? 'failed'}` }
    if (written.action !== 'submitted' && written.action !== 'idempotent') {
      return alert(`review_writeback_${written.action}`, `the Taskboard did not record the ${verdict} verdict (${written.reason ?? written.action})`)
    }
    await comment('verdict', `Review ${key.role}: ${verdict} at ${key.head} (one-shot job ${event.id}). Recorded on review request ${key.requestId}.${typeof native === 'object' ? ` Native review ${native.id}: ${native.url}` : ''}`)
    await releaseLedger(deps.ledger, event, key)
    return { ack: true, outcome: 'verdict_recorded', detail: verdict }
  }
  if (status === 'refused' && String(event.reason ?? '').includes(HEAD_MOVED)) return alert('review_request_head_moved', 'Submit a new immutable Taskboard review request for the current PR head')
  if (['failed', 'timed_out', 'cancelled', 'refused'].includes(status)) {
    await comment('terminal', `Review ${key.role} for request ${key.requestId} ended ${status} without a verdict (job ${event.id}${event.reason ? `: ${String(event.reason).slice(0, 200)}` : ''}).`)
    await releaseLedger(deps.ledger, event, key)
    return { ack: true, outcome: 'reported', detail: status }
  }
  if (status === 'retried') return { ack: true, outcome: 'reported', detail: 'retried' }
  return alert('review_status_unknown', `unknown result status ${JSON.stringify(status.slice(0, 40))}`)
}

async function releaseLedger(ledger: ReviewLedger, event: OneshotResultEvent, key: ReviewKey): Promise<void> {
  const active = await ledger.readActive(reviewIntakeKey(key)).catch(() => null)
  if (active && active.id === event.intake_entry_id) await ledger.clear(reviewIntakeKey(key), active.id).catch(() => false)
}

