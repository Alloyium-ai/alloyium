import {collectReviewBrief, reviewEvidenceApi, type ReviewTicket} from './taskboard_review_brief.ts'
import {nativeCurrentCiReader} from './taskboard_current_ci.ts'
import { discoverReleasePrs, requestReleaseReviews} from './taskboard_release_sources.ts'
import {configuredOneshotForgejoToken} from './taskboard_oneshot_queue.ts'
import {listAllCursors, listAll, readReleasePolicy, decisiveReviews} from './taskboard_release_flow.ts'
import {readReviewAdmission,type ReviewAdmission} from './taskboard_review_admission.ts'
import {dispatchAuthorFix} from './taskboard_author_fix.ts'
import {hostMergeProof} from './taskboard_merge_proof.ts'
import {codexWriteAuthorizationInput, loadRuntimeConfigLegacySource} from '../runtime/runtime_config_legacy_source.ts'
import { TaskboardReleaseRuntime, orchestratorApi } from './taskboard_release_runtime.ts'
import {readReviewPeers, leastBusyReviewer} from './taskboard_review_pool.ts'
import { createHash } from 'node:crypto'
import { readFileSync } from 'node:fs'
import { resolveDispatcherModel } from '../codex/local_model_routing.ts'
import { receiptTtlSec, RedisOneshotIntakeLedger } from './taskboard_oneshot_receipts.ts'
import { resolveReviewCheckout, reviewRepositoryFromWorktree } from './taskboard_review_checkout.ts'
import { connect, AckPolicy, DeliverPolicy } from 'nats'
import { createResilientRedis } from '../transport/redis_client.ts'
import path from 'node:path'
import { A2AChannel } from '../transport/a2a-channel.ts'
import { BLOB_KEY_PREFIX, buildClaimCheckedInput, delBlob, getBlob, type BlobRedis } from '../transport/output_transport.ts'
import { NatsTaskboardEventPublisher } from './taskboard_event_bridge.ts'
import { retryBusStep } from '../transport/bus_startup_retry.ts'
import { awaitChannelStarted, channelResolver, dispatcherBusRetryDeps, failStartup, startupReleaseTimeoutMs, type StoppableChannel } from './taskboard_dispatch_startup.ts'
import type { RecoveryPolicySource } from '../transport/bus_startup_retry.ts'
import { canonicalReviewRole, reviewRoleEnvSuffix, reviewTokenForRole, reviewTokensFromEnv, taskboardV2TokenFromEnv } from './taskboard_review_tokens.ts'
import { deploymentContractRequired } from '../../deployment_contract.ts'
import { authorizeRuntimeCapability, runtimeConfigResolverFromRedis } from '../runtime/runtime_config_consumer.ts'
import { resolveOneshotExecution } from './taskboard_oneshot_routing.ts'
import {
  ONESHOT_REVIEW_RECEIPT_PREFIX,
  dispatchOneshotReview,
  handleOneshotReviewResult,
  isOneshotReviewKey,
  readPullRequestState,
  resolveReviewRoute,
  type ReviewDispatchInput,
  type ReviewDispatchResult,
  type ReviewRouteDecision,
} from './taskboard_oneshot_review.ts'
import { isValidCwdRef } from '../codex/codex_build_authz.ts'
import { VerdictBindings } from '../forgejo/forgejo_verdict_delivery.ts'
import { createDelegatedVerdictBinding } from '../review/verdict_delegated_binding.ts'
import { sanitizeTaskboardError, sanitizeTaskboardText, taskAssignmentAgentId } from './taskboard_tools.ts'
import {
  RedisDispatchAuditStorage, TaskboardDispatchAudit, readDispatchReliabilityPolicy, dispatchHttpDeadline,
  settleAuditedTaskboardMessage, admitTaskboardRedelivery,
} from './taskboard_dispatch_reliability.ts'
import {
  resolveTaskboardProjectRepo,
  taskboardRepoResolutionEnabled,
  taskboardRuntimeConfigResolver,
  type TaskboardProjectRepoResolver,
} from './taskboard_project_repo_resolver.ts'
import {
  ONESHOT_ANSWER_TIMEOUT_MS_DEFAULT,
  ONESHOT_AWAIT_SWEEP_MS_DEFAULT,
  ONESHOT_COMMENTED_TTL_SEC_DEFAULT,
  ONESHOT_REQUESTER,
  ONESHOT_RESULTS_STREAM,
  ONESHOT_RESULTS_GROUP,
  ONESHOT_RESULTS_SWEEP_MS_DEFAULT,
  OneshotAwaitWatchdog,
  OneshotIntakeClient,
  OneshotResultsConsumer,
  OneshotTimeoutNoticeLedger,
  compareOneshotStreamIds,
  isOneshotSettleNonRetryable,
  oneshotAwaitTimeoutComment,
  oneshotSettlementErrorText,
  oneshotTtlSec,
  oneshotPriority,
  oneshotIntakeComment,
  oneshotIntakeFailureComment,
  oneshotTaskPersonaIssue,
  oneshotIdempotencyKey,
  ONESHOT_INTAKE_RETRYABLE_ERRORS,
  type OneshotIntakeLedger,
  type OneshotBranchLister,
  type OneshotRedis,
  type OneshotRuntimeConfig,
  type OneshotTimeoutNoticeKind,
} from './taskboard_oneshot_queue.ts'
import {
  TASKBOARD_EVENT_STREAM,
  TASKBOARD_EVENT_SUBJECT,
  TASKBOARD_EVENT_SCHEMA,
  type TaskboardEventEnvelope,
} from './taskboard_event_core.ts'
import {
  AGENT_RUN_CLAIM_CONTRACT_VERSION,
  AGENT_RUN_CLAIM_DEFAULT_LEASE_SECONDS,
  AGENT_RUN_CLAIM_MIN_LEASE_SECONDS,
  buildAgentRunClaimRequest,
  clampLeaseSeconds,
  exactString,
  isCompleteReviewBinding,
  parseAgentRunClaimRecoveryResponse,
  parseAgentRunClaimResponse,
  type AgentRunClaimCredentials,
  type AgentRunReviewBinding,
} from './taskboard_agent_run_claim.ts'
export type { TaskboardEventEnvelope } from './taskboard_event_core.ts'

export type TaskboardCodexSandbox = 'read-only' | 'workspace-write' | 'danger-full-access'

export type CodexJobRequest = {
  schema: 'codex.job.request.v1'
  job_id: string
  thread_key: string
  input: Array<{ type: 'text'; text: string }>
  sandbox: TaskboardCodexSandbox
  approval_policy: 'never'
  cwd?: string
  cwd_ref?: string
  // Dispatcher-only launch source. It is consumed before the job is forwarded
  // and never substitutes for the worker cwd returned by the launcher.
  launch_worktree?: string
  budget_policy: { max_primary_used_percent: number }
  // the brokering dispatcher's own id, so the launched worker routes its terminal replies back to
  // the dispatcher (not the transport `from`). Optional/back-compat: absent → worker replies to `from`.
  reply_to?: string
  task_id?: number | null
  agent_run_id?: number
  event_id?: string
  model?: string
  endpoint_id?: string
  security_review?: { purpose: 'internal-security-review'; program: 'daybreakBlue' }
  taskboard_url?: string
  task_context?: Record<string, unknown>
  taskboard?: {
    task_id: number | null
    agent_run_id?: number
    event_id: string
    taskboard_url?: string
  }
  input_preview?: boolean
  input_ref?: { result_ref: string; sha256: string; len: number }
}

/**
 * How a dispatched job reaches the party that replies (G2-1, consolidation 2026-11-11).
 * `direct`: the replier receives the dispatcher's own transport envelope, so corr and thread bind
 * the reply (30a #738). The launch path is direct too: the broker only launches the worker, and the
 * dispatcher then sends the job to that worker itself (launchThenSend -> sendDirect), so the worker's
 * corr is the dispatcher's own transport id. `forwarded`: a gateway forward produces the reply; corr
 * and thread are not identity evidence (06a #554, ticket 12603). A record without a mode (written
 * before G2-1, or rebuilt from the run row after a restart) follows the forwarded rule.
 */
export type ReplyBinding = 'direct' | 'forwarded'

/**
 * The route of a commit-bound review (G2-2). `pool`: a selected pool peer reviews in its own
 * working directory, so its terminal reply must attest the pinned commit before it is a verdict.
 * `unproven`: the record was rebuilt from the run row (restart, admission replay); the row stores
 * no route and no worktree, so nothing proves an exact checkout and the reply must attest too
 * (review #831 round 2 G2-R2-1, fail closed).
 */
export type ReviewRoute = 'pool' | 'unproven'

export type CodexJobSendResult = {
  ok: boolean
  id?: string
  /** The reply binding of a successful send; absent when the sender does not know it. */
  reply_binding?: ReplyBinding
  error?: string
  target_agent_id?: string
  launch_message_id?: string
  launch_job_id?: string
}

// Only this dispatch owns its new blob. The broker request has no input_ref.
// Retain the blob only after a worker-job send may have published its ref.
// A preexisting input_ref stays with its caller.
type DispatchInputBlob = { redis: BlobRedis; ref: string; state: 'owned' | 'cleanup_attempted' | 'retained' }
type PreparedDispatchInput = { ok: true; job: CodexJobRequest; blob?: DispatchInputBlob } | { ok: false; error: string }

async function discardUnsentInput(blob?: DispatchInputBlob): Promise<void> {
  if (!blob || blob.state !== 'owned') return
  blob.state = 'cleanup_attempted'
  await delBlob(blob.redis, blob.ref)
}

function retainInput(blob?: DispatchInputBlob): void {
  if (blob) blob.state = 'retained'
}

// These a2a_send results are returned before JetStream publication or after
// explicit subject denial. publish_failed, missing results and throws are unknown.
const DEFINITE_SEND_REJECTIONS = new Set([
  'bad_recipient', 'self_send', 'bad_body', 'body_too_large', 'bad_type',
  'bad_corr', 'bad_thread', 'bad_ttl', 'bad_direct_encryption',
  'bad_requires_features', 'bad_attrs', 'reserved_attr', 'rate_limited',
  'a2a_disabled', 'unknown_tool', 'peer_feature_unsupported', 'direct_encryption_unavailable',
  'direct_encryption_failed', 'sign_failed', 'subject_denied',
])

function definitelyUnsent(result: { ok: boolean; error?: string } | null): boolean {
  return result?.ok === false && DEFINITE_SEND_REJECTIONS.has(result.error ?? '')
}

export type AgentRunRecord = { id: number; status?: string; [key: string]: unknown }

export type TaskboardReviewVerdict = 'APPROVE' | 'REQUEST_CHANGES' | 'COMMENT'
export type TaskboardReviewSubmission = {
  verdict: TaskboardReviewVerdict
  // Optional: Chore / no-PR review tasks have no commit-bound artifact, so the verdict is
  // submitted commit-less. The server accepts a commit-less verdict for those tasks.
  commit_sha?: string
  findings_md?: string
  findings?: Array<Record<string, unknown>>
}
export type TaskboardReviewWritebackResult =
  | { action: 'submitted'; verdict: TaskboardReviewVerdict; review_id?: number | string }
  | { action: 'idempotent'; verdict: TaskboardReviewVerdict; review_id?: number | string }
  | { action: 'blocked'; reason: 'missing_role_credential'; role: string }
  | { action: 'conflict'; reason: 'server_conflict'; status: number }
  | { action: 'skipped'; reason: string }
  | { action: 'failed'; reason: 'transport_failure' | 'server_failure'; status?: number }

type TaskboardReviewWritebackAttempt = {
  result: TaskboardReviewWritebackResult
  submission?: TaskboardReviewSubmission
}

export type TaskboardRunStore = {
  createOrReuse(event: TaskboardEventEnvelope, targetAgentId: string): Promise<AgentRunRecord | null>
  update?(runId: number, update: Record<string, unknown>): Promise<void>
  findByJob?(jobId: string): Promise<AgentRunRecord | null>
  findBySession?(sessionId: string): Promise<AgentRunRecord | null>
  findPendingWritebacks?(): Promise<AgentRunRecord[]>
  /**
   * The run currently owning a ticket, for a writer that has no event in hand.
   *
   * The one-shot results consumer is exactly that writer: a `oneshot:results` entry carries the
   * ticket id and nothing else, and it is the only thing that can settle a queue-mode run.
   */
  findByTask?(taskId: number): Promise<AgentRunRecord | null>
  postComment?(taskId: number, agent: string, content: string, deliveryId?: string, operationId?: string): Promise<void>
  submitReview?(reviewRequestId: number, roleKey: string, submission: TaskboardReviewSubmission): Promise<TaskboardReviewWritebackResult>
  getReviewTicket?(taskId: number): Promise<ReviewTicket>
  /** The server task record's enrolled assignment agent, or null when it names none. */
  getTaskVerdictAssignment?(taskId: number): Promise<string | null>
  getTaskCommitSha?(taskId: number): Promise<string | null>
  getTaskBlockingStatus?(taskId: number): Promise<boolean>
}

export type CodexJobSender = {
  send(targetAgentId: string, job: CodexJobRequest): Promise<CodexJobSendResult>
}

export type IdempotencyStore = {
  has(key: string): boolean | Promise<boolean>
  mark(key: string): void | Promise<void>
}

export type ProcessTaskboardEventDeps = {
  sender: CodexJobSender
  reviewSender?: CodexJobSender
  reviewAdmission?(target:string,jobId:string,thread:string,messageId?:string):Promise<ReviewAdmission>
  /**
   * Track the reply record of a sent pool review before its admission wait replays early replies,
   * so a replayed terminal reply meets the pool route rules (G2-2), not a record without a route.
   */
  trackSent?(pending: PendingTaskboardJob): void
  runs?: TaskboardRunStore
  idempotency?: IdempotencyStore
  /**
   * Sink for bookkeeping failures that must not change the event's disposition. A swallowed
   * failure leaves a run row nobody can settle or diagnose, so these are logged, never dropped.
   */
  log?: (message: string) => void
  /** Shared audited runtime plane for intake comment rendering. */
  oneshotRuntimeConfig?: OneshotRuntimeConfig | null
  /**
   * Live Forgejo deadline (`http_deadline_ms` of the signed `taskboard.dispatcher.reliability`
   * row), read on each use. Committed review checkout refuses without it.
   */
  httpDeadlineMs?: () => Promise<number>
  /** Required when `TASKBOARD_DISPATCH_DELIVERY=oneshot-queue`; absent means that mode is misconfigured. */
  oneshot?: { submit(request: Parameters<OneshotIntakeClient['submit']>[0]): ReturnType<OneshotIntakeClient['submit']> }
  /**
   * Registers a dispatched ticket as awaiting its result ({@link OneshotAwaitWatchdog}).
   *
   * Optional because the queue mode works without it; what it buys is the bound. Without a
   * watchdog a queue outage leaves the ticket In Progress and its run on `spawning` forever.
   * A registration failure never changes the dispatch outcome — the intake is already durable.
   */
  oneshotAwait?: {
    track(input: {
      taskId: number
      intakeEntryId?: string | null
      dispatchedAt?: number
      newBuild?: boolean
    }): Promise<void>
  }
  /**
   * Releases a ticket's "timeout notice already posted" marker when a NEW build is armed
   * ({@link OneshotTimeoutNoticeLedger}).
   *
   * The notice is scoped to one build episode: it stops one dying run-row update from re-posting
   * the same comment every sweep, and it must not also silence the notice for the next build. A
   * duplicate intake is not a new episode and never clears it.
   */
  oneshotNotices?: { clear(taskId: number): Promise<void> }
  /**
   * review requests routed by the signed `review.route` (codex | oneshot) per project
   * and role. Absent: every review request takes the Codex path, as before.
   */
  reviewRouting?: OneshotReviewRouting
}

export type ProcessTaskboardEventOpts = {
  defaultAgentId?: string
  defaultCwd?: string
  taskboardUrl?: string
  maxPrimaryUsedPercent?: number
  // this dispatcher's own agent id, stamped as reply_to so launched workers route terminal
  // replies back here. Defaults from env (A2A_AGENT_ID / TASKBOARD_DISPATCH_AGENT_ID) when unset.
  replyTo?: string
  resolveRepo?: boolean
  repoResolver?: TaskboardProjectRepoResolver
}

const DEFAULT_DISPATCHER_REPLY_TO = process.env.A2A_AGENT_ID ?? process.env.TASKBOARD_DISPATCH_AGENT_ID ?? 'taskboard-dispatcher'
const DEFAULT_REQUIRE_TARGET_PRESENCE = true
const LAUNCH_REQUEST_SCHEMA = 'a2a.launch.request.v1'
const LAUNCH_RESULT_SCHEMA = 'a2a.launch.result.v1'
const LAUNCH_RESULT_CWD_MAX_BYTES = 768

export type TaskboardLaunchRequest = {
  schema: typeof LAUNCH_REQUEST_SCHEMA
  job_id: string
  label: string
  mode: string
  role: string
  profile_id: string
  soul_ref: string
  profile_required: boolean
  cleanup_policy: string
  reply_to?: string
  worktree?: string
  policy: {
    allow_write: boolean
    sandbox: string
    /** Explicit model for the launched worker. Set by the dispatcher service only
     *  (TASKBOARD_DISPATCH_MODEL); never a global routing default. */
    model?: string
    turn_timeout_ms?: number
    role_scopes?: string[]
    write_requesters?: string[]
  }
}
export type ProcessTaskboardEventResult =
  | { action: 'ignored'; reason: 'duplicate' | 'unsupported_event' | 'not_in_progress' | 'already_in_progress' | 'self_development' | 'unsupported_development_mode' | 'claim_not_dispatchable'; event_id: string; claim_disposition?: string }
  | { action: 'sent'; event_id: string; target: string; job_id: string; agent_run_id?: number; message_id?: string; dispatch_admitted?: true; delivery?: DispatchDelivery; reply_binding?: ReplyBinding; review_route?: ReviewRoute }
  | { action: 'dispatch_failed'; event_id: string; target: string; job_id: string; agent_run_id?: number; error: string }

export type TaskboardDispatch = {
  event: TaskboardEventEnvelope
  task_id: number | null
  fire_generation: number | null
  event_id: string
  taskboard_url?: string
  target_agent_id: string
  task: Record<string, unknown>
}

export type TaskboardRouteResult =
  | { action: 'dispatch'; dispatch: TaskboardDispatch }
  | { action: 'observe'; reason: 'unsupported_schema' | 'unsupported_event_type' | 'status_not_in_progress' | 'already_in_progress' | 'self_development' | 'unsupported_development_mode' | 'review_target_unconfigured' | 'review_commit_unbound' }
type TaskboardObserveReason = Extract<TaskboardRouteResult, { action: 'observe' }>['reason']

export type TaskboardEventDispatcherResult =
  | { action: 'observed'; ack: true; reason: TaskboardObserveReason; event_id?: string }
  | { action: 'duplicate'; ack: true; reason: 'duplicate'; event_id: string; task_id: number | null; agent_run_id?: number | string }
  | { action: 'dispatched'; ack: true; event_id: string; task_id: number | null; target_agent_id: string; job_id: string; agent_run_id?: number | string; message_id?: string }
  | { action: 'dispatch_failed'; ack: false; event_id: string; task_id: number | null; target_agent_id: string; job_id: string; agent_run_id?: number | string; error: string }

export type CodexJobReply =
  | { kind: 'accepted'; job_id: string; corr?: string; from?: string; msg: Record<string, unknown> }
  | { kind: 'completed'; job_id: string; corr?: string; from?: string; status?: string; output?: string; result_ref?: string; output_preview?: boolean; msg: Record<string, unknown> }
  | { kind: 'failed'; job_id: string; corr?: string; from?: string; error: string; msg: Record<string, unknown> }
  | { kind: 'rejected'; job_id: string; corr?: string; from?: string; reason: string; detail?: string; msg: Record<string, unknown> }
  | { kind: 'ignore'; reason: string; reply_kind?: CodexJobReplyKind }

type CodexJobReplyKind = 'accepted' | 'completed' | 'failed' | 'rejected'

// Protocol schema names from codex_gateway.ts. A recognized schema without a job ID is malformed.
// A Map lookup cannot resolve inherited object keys such as `constructor`.
const CODEX_JOB_REPLY_SCHEMAS: ReadonlyMap<unknown, CodexJobReplyKind> = new Map<unknown, CodexJobReplyKind>([
  ['codex.job.accepted.v1', 'accepted'],
  ['codex.job.completed.v1', 'completed'],
  ['codex.job.failed.v1', 'failed'],
  ['codex.job.rejected.v1', 'rejected'],
])

export type PendingTaskboardJob = {
  corr?: string
  job_id: string
  thread_key?: string
  event_id: string
  task_id: number | null
  agent_run_id?: number
  target: string
  review_request_id?: number
  review_role_key?: string
  review_commit_sha?: string
  review_commitless?: boolean
  dispatch_admitted?: boolean
  /** Absent on a record written before G2-1: such a record follows the forwarded rule. */
  reply_binding?: ReplyBinding
  /** `pool`: a commit-bound verdict needs the reply's commit attestation (G2-2). */
  review_route?: ReviewRoute
}

const DEFAULT_AGENT_ID = 'host-ops-gw'
const TASKBOARD_SOURCE_COMPONENT = 'a2a-taskboard-dispatcher'
const TASK_STATUS_CHANGED_EVENT_TYPE = 'task.status_changed'
const TASK_REVIEW_REQUESTED_EVENT_TYPE = 'task.review_requested'
const TOKEN_RE = /^[a-z0-9-]{1,64}$/
/**
 * Hard deadline for a single Taskboard HTTP request, in ms (env: TASKBOARD_DISPATCH_HTTP_TIMEOUT_MS).
 *
 * A healthy LAN taskboard answers in well under a second; 30 s leaves huge headroom while still
 * failing a black-holed connection fast enough that the one-shot results sweep (default 30 s)
 * retries the pending entry instead of a restart being the only retry.
 */
export const TASKBOARD_HTTP_TIMEOUT_MS_DEFAULT = 30_000

export class MemoryIdempotencyStore implements IdempotencyStore {
  private seen = new Set<string>()
  has(key: string): boolean { return this.seen.has(key) }
  mark(key: string): void { this.seen.add(key) }
}

export class InMemoryTaskboardAgentRunStore {
  private runs = new Map<string, number | string>()
  constructor(private idFactory: (dispatch: TaskboardDispatch) => number | string = (dispatch) => `run-${dispatch.task_id ?? dispatch.event_id}`) {}
  prepareAgentRun(dispatch: TaskboardDispatch): { action: 'dispatch' | 'duplicate'; agent_run_id?: number | string } {
    const key = dispatch.event_id
    const existing = this.runs.get(key)
    if (existing != null) return { action: 'duplicate', agent_run_id: existing }
    const id = this.idFactory(dispatch)
    this.runs.set(key, id)
    return { action: 'dispatch', agent_run_id: id }
  }
}

export function routeTaskboardEvent(input: unknown, opts: { defaultAgentId?: string; reviewTarget?: string } = {}): TaskboardRouteResult {
  if (!isTaskboardEvent(input)) return { action: 'observe', reason: 'unsupported_schema' }
  if (![TASK_STATUS_CHANGED_EVENT_TYPE, TASK_REVIEW_REQUESTED_EVENT_TYPE].includes(input.event_type)) {
    return { action: 'observe', reason: 'unsupported_event_type' }
  }
  const task = taskPayload(input)
  if (input.event_type === TASK_STATUS_CHANGED_EVENT_TYPE && normalizeStatus(payloadRecord(input).to_status) === 'in progress') {
    if (task.development_mode != null && task.development_mode !== 'queued') {
      return { action: 'observe', reason: task.development_mode === 'self' ? 'self_development' : 'unsupported_development_mode' }
    }
    if (normalizeStatus(payloadRecord(input).from_status) === 'in progress') return { action: 'observe', reason: 'already_in_progress' }
  }
  if (!shouldDispatchTaskboardEvent(input)) return { action: 'observe', reason: 'status_not_in_progress' }
  if (input.event_type === TASK_REVIEW_REQUESTED_EVENT_TYPE && reviewCommitBinding(input).kind === 'unbound') {
    return { action: 'observe', reason: 'review_commit_unbound' }
  }
  const target = opts.reviewTarget ?? targetAgentForEvent(input, opts.defaultAgentId ?? process.env.TASKBOARD_DISPATCH_DEFAULT_AGENT_ID ?? DEFAULT_AGENT_ID)
  if (!target) return { action: 'observe', reason: 'review_target_unconfigured' }
  return {
    action: 'dispatch',
    dispatch: {
      event: input,
      task_id: input.scope.task_id,
      fire_generation: input.idempotency.fire_generation,
      event_id: input.event_id,
      ...(input.source.taskboard_url ? { taskboard_url: input.source.taskboard_url } : {}),
      target_agent_id: target,
      task,
    },
  }
}

export class TaskboardEventDispatcher {
  constructor(private opts: {
    defaultAgentId?: string
    cwd?: string
    taskboardUrl?: string
    resolveRepo?: boolean
    repoResolver?: TaskboardProjectRepoResolver
    /** Live Forgejo deadline from the signed reliability row; see ProcessTaskboardEventDeps. */
    httpDeadlineMs?: () => Promise<number>
    // stamped as reply_to so launched workers route terminal replies back to this dispatcher.
    replyTo?: string
    hooks?: { prepareAgentRun?: (dispatch: TaskboardDispatch) => { action: 'dispatch' | 'duplicate'; agent_run_id?: number | string } | Promise<{ action: 'dispatch' | 'duplicate'; agent_run_id?: number | string }> } | InMemoryTaskboardAgentRunStore
    sendJob: (input: { target_agent_id: string; job: CodexJobRequest; event: TaskboardEventEnvelope; dispatch: TaskboardDispatch }) => { ok: boolean; id?: string; error?: string } | Promise<{ ok: boolean; id?: string; error?: string }>
  }) {}

  async handle(input: unknown): Promise<TaskboardEventDispatcherResult> {
    const route = routeTaskboardEvent(input, { defaultAgentId: this.opts.defaultAgentId })
    if (route.action === 'observe') {
      if ((route.reason === 'review_target_unconfigured' || route.reason === 'review_commit_unbound') && isTaskboardEvent(input)) {
        const role = reviewRoleKey(input) ?? 'unknown'
        return {
          action: 'dispatch_failed',
          ack: false,
          event_id: input.event_id,
          task_id: input.scope.task_id,
          target_agent_id: route.reason === 'review_target_unconfigured'
            ? `unconfigured-${safeId(role)}`
            : `unbound-commit-${safeId(role)}`,
          job_id: jobIdForEvent(input),
          error: route.reason,
        }
      }
      return { action: 'observed', ack: true, reason: route.reason, event_id: isTaskboardEvent(input) ? input.event_id : undefined }
    }

    const prepared = await this.opts.hooks?.prepareAgentRun?.(route.dispatch)
    if (prepared?.action === 'duplicate') {
      return {
        action: 'duplicate',
        ack: true,
        reason: 'duplicate',
        event_id: route.dispatch.event_id,
        task_id: route.dispatch.task_id,
        ...(prepared.agent_run_id != null ? { agent_run_id: prepared.agent_run_id } : {}),
      }
    }

    const resolvedCwd = await resolveDispatchCwd(route.dispatch, {
      cwd: this.opts.cwd,
      taskboardUrl: this.opts.taskboardUrl ?? route.dispatch.taskboard_url ?? route.dispatch.event.source.taskboard_url,
      resolveRepo: this.opts.resolveRepo,
      repoResolver: this.opts.repoResolver,
      ...(this.opts.httpDeadlineMs ? { httpDeadlineMs: this.opts.httpDeadlineMs } : {}),
    })
    if (!resolvedCwd.ok) {
      return {
        action: 'dispatch_failed',
        ack: false,
        event_id: route.dispatch.event_id,
        task_id: route.dispatch.task_id,
        target_agent_id: route.dispatch.target_agent_id,
        job_id: jobIdForEvent(route.dispatch.event),
        ...(prepared?.agent_run_id != null ? { agent_run_id: prepared.agent_run_id } : {}),
        error: resolvedCwd.error,
      }
    }

    const job = buildCodexJobRequest(route.dispatch, {
      cwd: resolvedCwd.cwd,
      launchWorktree: resolvedCwd.launchWorktree,
      agentRunId: typeof prepared?.agent_run_id === 'number' ? prepared.agent_run_id : undefined,
      taskboardUrl: this.opts.taskboardUrl,
      ...(this.opts.replyTo ? { replyTo: this.opts.replyTo } : {}),
    })
    if (prepared?.agent_run_id != null && typeof prepared.agent_run_id !== 'number') {
      ;(job as any).agent_run_id = prepared.agent_run_id
      ;(job.task_context as any).agent_run_id = prepared.agent_run_id
    }
    const sent = await this.opts.sendJob({ target_agent_id: route.dispatch.target_agent_id, job, event: route.dispatch.event, dispatch: route.dispatch })
    if (!sent.ok) {
      return {
        action: 'dispatch_failed',
        ack: false,
        event_id: route.dispatch.event_id,
        task_id: route.dispatch.task_id,
        target_agent_id: route.dispatch.target_agent_id,
        job_id: job.job_id,
        ...(prepared?.agent_run_id != null ? { agent_run_id: prepared.agent_run_id } : {}),
        error: classifyDispatchError(sent.error),
      }
    }
    return {
      action: 'dispatched',
      ack: true,
      event_id: route.dispatch.event_id,
      task_id: route.dispatch.task_id,
      target_agent_id: route.dispatch.target_agent_id,
      job_id: job.job_id,
      ...(prepared?.agent_run_id != null ? { agent_run_id: prepared.agent_run_id } : {}),
      ...(sent.id ? { message_id: sent.id } : {}),
    }
  }
}

export class TaskboardReplyHandler {
  private byJob = new Map<string, PendingTaskboardJob>()
  private replyChains = new Map<string, Promise<unknown>>()

  constructor(private opts: {
    runs?: TaskboardRunStore
    commentAgent?: string
    log?: (...args: any[]) => void
    audit?: Pick<TaskboardDispatchAudit, 'record' | 'confirm'>
    outputRedis?: BlobRedis
  } = {}) {}

  track(job: PendingTaskboardJob): void {
    this.byJob.set(job.job_id, job)
  }

  async handleInbound(content: string, attrs: Record<string, unknown>): Promise<{ action: 'ignored' | 'updated'; reply?: CodexJobReply; run_id?: number }> {
    const reply = classifyCodexJobReply(content, attrs)
    if (reply.kind === 'ignore') {
      if (reply.reply_kind) await this.recordMalformedReply(reply.reply_kind, reply.reason, attrs)
      return { action: 'ignored', reply }
    }
    const previous = this.replyChains.get(reply.job_id) ?? Promise.resolve()
    const current = previous.catch(() => {}).then(() => this.handleInboundSerial(content, attrs))
    this.replyChains.set(reply.job_id, current)
    try { return await current }
    finally { if (this.replyChains.get(reply.job_id) === current) this.replyChains.delete(reply.job_id) }
  }

  private async handleInboundSerial(content: string, attrs: Record<string, unknown>): Promise<{ action: 'ignored' | 'updated'; reply?: CodexJobReply; run_id?: number }> {
    let reply = classifyCodexJobReply(content, attrs)
    if (reply.kind === 'ignore') {
      return { action: 'ignored', reply }
    }
    // Preview text is never review evidence. Every preview resolves its checksum-verified reference.
    if (reply.kind === 'completed' && reply.output_preview) reply = await this.resolveCompletedOutput(reply)
    const pending = await this.resolvePending(reply)
    if (!pending?.agent_run_id || pending.task_id == null || !this.opts.runs?.update) {
      await this.recordUnmatched(reply, 'no_pending_run')
      return { action: 'ignored', reply }
    }
    if (!pending.reply_binding) this.opts.log?.('[taskboard-reply] reply_binding_legacy_record', { job_id: reply.job_id })
    if (!replyMatchesPending(reply, pending, attrs)) {
      await this.recordUnmatched(reply, 'job_sender_or_binding_mismatch')
      return { action: 'ignored', reply }
    }

    if (reply.kind === 'accepted') {
      await this.opts.runs.update(pending.agent_run_id, { status: 'spawning', session_id: reply.job_id })
      return { action: 'updated', reply, run_id: pending.agent_run_id }
    }

    if (reply.kind === 'completed') {
      if (reply.status && reply.status !== 'completed') {
        await this.opts.runs.update(pending.agent_run_id, {
          status: 'failed',
          failure_class: 'endpoint_non_terminal_success',
          failure_detail: sanitizeUpstreamError(`unexpected completion status: ${reply.status}`, 1500),
        })
        this.deletePending(pending)
        return { action: 'updated', reply, run_id: pending.agent_run_id }
      }
      await this.opts.runs.update(pending.agent_run_id, { status: 'running', session_id: reply.job_id })
      const unattested = reviewCommitAttestationFailure(reply, pending)
      if (unattested) return await this.failUnattestedReview(reply, pending, unattested)
      const reviewAttempt = await this.submitReviewIfRequested(reply, pending)
      const reviewWriteback = reviewAttempt?.result
      if (reviewWriteback && reviewAttempt?.submission && isRetryableReviewWriteback(reviewWriteback)) {
        await this.opts.runs.update(pending.agent_run_id, pendingReviewWritebackUpdate(reviewWriteback, reviewAttempt.submission))
        // Keep the terminal binding in memory. After restart, the durable running row and stored
        // bounded submission are discovered by retryPendingWritebacks().
        return { action: 'updated', reply, run_id: pending.agent_run_id }
      }
      if (reviewWriteback && !['submitted', 'idempotent'].includes(reviewWriteback.action)) {
        await this.opts.runs.update(pending.agent_run_id, {
          status: reviewWriteback.action === 'blocked' ? 'blocked' : 'failed',
          failure_class: reviewWritebackFailureClass(reviewWriteback),
          failure_detail: reviewWritebackFailureDetail(reviewWriteback),
        })
      } else {
        if (reviewWriteback) await this.confirmReview(reply, pending)
        await this.opts.runs.update(pending.agent_run_id, { status: 'succeeded' })
      }
      await this.opts.runs.postComment?.(
        pending.task_id,
        this.opts.commentAgent ?? 'taskboard-dispatcher',
        buildCodexReplyComment(reply, pending, reviewWriteback),
      ).catch(() => this.opts.log?.('[taskboard-reply] comment failed'))
      this.deletePending(pending)
      return { action: 'updated', reply, run_id: pending.agent_run_id }
    }

    if (reply.kind === 'failed') {
      await this.opts.runs.update(pending.agent_run_id, {
        status: 'failed',
        failure_class: codexFailureClass(reply.error),
        failure_detail: sanitizeUpstreamError(reply.error, 1500),
      })
      await this.opts.runs.postComment?.(
        pending.task_id,
        this.opts.commentAgent ?? 'taskboard-dispatcher',
        buildCodexReplyComment(reply, pending),
      ).catch(() => this.opts.log?.('[taskboard-reply] comment failed'))
      this.deletePending(pending)
      return { action: 'updated', reply, run_id: pending.agent_run_id }
    }

    await this.opts.runs.update(pending.agent_run_id, {
      status: 'endpoint_failed',
      failure_class: 'endpoint_invalid_response',
      failure_detail: sanitizeUpstreamError(`${reply.reason}${reply.detail ? `: ${reply.detail}` : ''}`, 1500),
    })
    await this.opts.runs.postComment?.(
      pending.task_id,
      this.opts.commentAgent ?? 'taskboard-dispatcher',
      buildCodexReplyComment(reply, pending),
    ).catch(() => this.opts.log?.('[taskboard-reply] comment failed'))
    this.deletePending(pending)
    return { action: 'updated', reply, run_id: pending.agent_run_id }
  }

  private async resolveCompletedOutput(reply: Extract<CodexJobReply, { kind: 'completed' }>): Promise<Extract<CodexJobReply, { kind: 'completed' }>> {
    const sha = stringValue(reply.msg.sha256)
    const len = reply.msg.len
    // Each refusal keeps the inbox reply for recovery and records no verdict from the preview.
    if (!reply.result_ref?.startsWith(BLOB_KEY_PREFIX) || !/^[a-f0-9]{64}$/.test(sha ?? '')
      || !Number.isSafeInteger(len) || (len as number) < 0) {
      await this.recordUnmatched(reply, 'invalid_output_reference', false)
      throw new Error('dispatcher_output_reference_invalid')
    }
    if (!this.opts.outputRedis) {
      await this.recordUnmatched(reply, 'output_reference_store_unconfigured', false)
      throw new Error('dispatcher_output_reference_unavailable')
    }
    const result = await getBlob(this.opts.outputRedis, { result_ref: reply.result_ref, sha256: sha!, len: len as number })
    if (!result.ok) {
      await this.recordUnmatched(reply, `output_reference_${result.reason}`, false)
      throw new Error('dispatcher_output_reference_unavailable')
    }
    return { ...reply, output: result.text, output_preview: false }
  }

  private async resolvePending(reply: Exclude<CodexJobReply, { kind: 'ignore' }>): Promise<PendingTaskboardJob | null> {
    const local = this.byJob.get(reply.job_id)
    if (local) return local
    const run = await this.opts.runs?.findByJob?.(reply.job_id).catch(() => null)
      ?? await this.opts.runs?.findBySession?.(reply.job_id).catch(() => null)
    if (!run || !durableDispatchAdmitted(run, reply.job_id)) return null
    const pending: PendingTaskboardJob = {
      job_id: stringValue(run.dispatch_job_id)!,
      corr: stringValue(run.dispatch_message_id)!,
      event_id: typeof run.trigger_event_id === 'string' ? run.trigger_event_id : reply.job_id,
      task_id: numberOrNull(run.task_id),
      agent_run_id: numberOrNull(run.id) ?? undefined,
      target: stringValue(run.dispatched_agent_id)!,
      thread_key: stringValue(run.dispatch_thread_key)!,
      review_request_id: numberOrNull(run.review_request_id),
      review_role_key: canonicalReviewRole(stringValue(run.role)) ?? undefined,
      review_commit_sha: stringValue(run.review_commit_sha) ?? undefined,
      review_commitless: run.review_commitless === true,
      dispatch_admitted: true,
      // G2-R2-1: the run row cannot prove the route of a commit-bound review, so its reply must attest.
      ...(stringValue(run.review_commit_sha) ? { review_route: 'unproven' as const } : {}),
    }
    this.track(pending)
    return pending
  }

  private async recordUnmatched(reply: Exclude<CodexJobReply, { kind: 'ignore' }>, reason: string,
    verdictEvidence = true): Promise<void> {
    this.opts.log?.('[taskboard-reply] unmatched reply', { ...safeReplyLogContext(reply), reason })
    const review = verdictEvidence && reply.kind === 'completed'
      ? extractTaskboardReviewResult(reply.output ?? '') ?? normalizeTaskboardReviewResult(reply.msg) : null
    const binding = parseReviewJobId(reply.job_id)
    await this.opts.audit?.record({
      kind: 'unmatched_reply', job_id: reply.job_id, reply_kind: reply.kind,
      state: 'unattributed-pending-confirmation', reason: publishedUnmatchedReason(reason),
      reviewer_agent_id: reply.from && TOKEN_RE.test(reply.from) ? reply.from : 'invalid',
      ...(binding ? { review_request_id: binding.requestId } : {}),
      ...(review ? { verdict: review.verdict,
        ...(/^[a-f0-9]{40,64}$/.test(review.commit_sha ?? '') ? { commit_sha: review.commit_sha } : {}) } : {}),
    })
  }

  /** Audit before return so the inbox cannot mark a malformed job reply handled without a record. */
  private async recordMalformedReply(replyKind: CodexJobReplyKind, reason: string,
    attrs: Record<string, unknown>): Promise<void> {
    // buildA2AAttrs writes `id` and `from` from the verified envelope after any sender attrs.
    const envelopeId = typeof attrs.id === 'string' && attrs.id.length > 0 ? attrs.id : null
    if (!envelopeId) throw new Error('dispatcher_reply_envelope_id_invalid')
    const from = stringValue(attrs.from)
    const reviewer = from && TOKEN_RE.test(from) ? from : 'invalid'
    this.opts.log?.('[taskboard-reply] malformed reply',
      { kind: replyKind, envelope_id: safeId(envelopeId), from: reviewer, reason })
    await this.opts.audit?.record({ kind: 'malformed_reply', job_id: `a2a-envelope-${envelopeId}`,
      envelope_id: envelopeId, reply_kind: replyKind, reason, reviewer_agent_id: reviewer })
  }

  /**
   * G2-2: a pool review reply that does not attest the pinned commit is not a verdict. The run ends
   * with the named failure and the same retryable alert as the other review route failures.
   */
  private async failUnattestedReview(reply: Extract<CodexJobReply, { kind: 'completed' }>, pending: PendingTaskboardJob,
    reason: ReviewCommitAttestationFailure): Promise<{ action: 'updated'; reply: CodexJobReply; run_id: number }> {
    const runId = pending.agent_run_id!
    const route = pending.review_route === 'pool' ? 'pool review reply' : 'review reply of a rebuilt record (route not provable)'
    await this.opts.runs!.update(runId, { status: 'failed', failure_class: reason,
      failure_detail: `${route} does not attest the pinned commit ${pending.review_commit_sha}` })
    this.opts.log?.('[taskboard-reply] review_route_alert', { job_id: safeId(pending.job_id), task_id: pending.task_id, reason })
    if (pending.task_id != null) {
      await this.opts.runs!.postComment?.(pending.task_id, this.opts.commentAgent ?? 'taskboard-dispatcher',
        `Review request ${pending.review_request_id ?? '(unknown)'} (${pending.review_role_key ?? 'unknown role'}) needs attention: ${reason}. `
        + `The reviewer reply did not attest commit ${pending.review_commit_sha}; no verdict was recorded. Request the review again.`,
      ).catch(() => this.opts.log?.('[taskboard-reply] comment failed'))
    }
    this.deletePending(pending)
    return { action: 'updated', reply, run_id: runId }
  }

  private async confirmReview(reply: Extract<CodexJobReply, { kind: 'completed' }>, pending: PendingTaskboardJob): Promise<void> {
    const review = extractTaskboardReviewResult(reply.output ?? '') ?? normalizeTaskboardReviewResult(reply.msg)
    if (!review) return
    await this.opts.audit?.confirm({ kind: 'confirmed_reply', job_id: pending.job_id,
      reviewer_agent_id: pending.target, review_request_id: pending.review_request_id,
      role_key: pending.review_role_key, commit_sha: pending.review_commit_sha, verdict: review.verdict })
  }

  private async submitReviewIfRequested(
    reply: Extract<CodexJobReply, { kind: 'completed' }>,
    pending: PendingTaskboardJob,
  ): Promise<TaskboardReviewWritebackAttempt | undefined> {
    if (pending.review_request_id == null || !pending.review_role_key) return undefined
    if (!this.opts.runs?.submitReview) {
      return { result: { action: 'skipped', reason: 'run store does not support V2 review submission' } }
    }

    const extracted = extractTaskboardReviewResult(reply.output ?? '') ?? normalizeTaskboardReviewResult(reply.msg)
    if (!extracted) {
      const suffix = reply.output_preview ? '; output was claim-checked and preview text did not include the block' : ''
      return { result: { action: 'skipped', reason: `missing taskboard_review_result JSON block${suffix}` } }
    }

    // A review request is bound to the commit captured at dispatch. Worker output is evidence, not
    // authority, and the task's newer head must never replace that immutable request-bound commit.
    // Commit-less review requests remain supported only when the authoritative request explicitly
    // carried the commitless marker. Absence alone is never interpreted as commit-less.
    const commitSha = pending.review_commit_sha
    if (!commitSha && !pending.review_commitless) {
      return { result: { action: 'conflict', reason: 'server_conflict', status: 409 } }
    }
    if (extracted.commit_sha && extracted.commit_sha !== commitSha) {
      return { result: { action: 'conflict', reason: 'server_conflict', status: 409 } }
    }

    const submission = boundedReviewSubmission(extracted, commitSha)
    submission.findings_md = reviewProvenance(pending, submission.findings_md)
    try {
      return { result: await this.opts.runs.submitReview(pending.review_request_id, pending.review_role_key, submission), submission }
    } catch {
      return { result: { action: 'failed', reason: 'transport_failure' }, submission }
    }
  }

  async retryPendingWritebacks(): Promise<number> {
    const runs = await this.opts.runs?.findPendingWritebacks?.().catch(() => []) ?? []
    let completed = 0
    for (const run of runs) {
      const runId = numberOrNull(run.id)
      const requestId = numberOrNull(run.review_request_id)
      const role = canonicalReviewRole(stringValue(run.role))
      const submission = storedReviewSubmission(run)
      if (!runId || !this.opts.runs?.update) continue
      if (requestId == null || !role || !submission || !this.opts.runs.submitReview) {
        try {
          await this.opts.runs.update(runId, terminalReviewWritebackUpdate(
            'review_writeback_invalid_stored_submission',
            'Stored review writeback is incomplete and cannot be retried safely',
          ))
          completed++
        } catch {}
        continue
      }
      let result: TaskboardReviewWritebackResult
      try {
        result = await this.opts.runs.submitReview(requestId, role, submission)
      } catch {
        result = { action: 'failed', reason: 'transport_failure' }
      }
      if (result.action === 'submitted' || result.action === 'idempotent') {
        await this.opts.audit?.confirm({ kind: 'confirmed_reply', job_id: stringValue(run.dispatch_job_id)!,
          reviewer_agent_id: stringValue(run.dispatched_agent_id)!, review_request_id: requestId,
          role_key: role, commit_sha: submission.commit_sha, verdict: submission.verdict })
        await this.opts.runs.update(runId, {
          status: 'succeeded',
          failure_class: null,
          failure_detail: null,
          review_writeback_verdict: null,
          review_writeback_commit_sha: null,
          review_writeback_commitless: null,
          review_writeback_findings_md: null,
          review_writeback_findings_json: null,
        })
        completed++
      } else if (isRetryableReviewWriteback(result)) {
        await this.opts.runs.update(runId, pendingReviewWritebackUpdate(result, submission)).catch(() => {})
      } else {
        try {
          await this.opts.runs.update(runId, terminalReviewWritebackUpdate(
            reviewWritebackFailureClass(result),
            reviewWritebackFailureDetail(result),
          ))
          completed++
        } catch {}
      }
    }
    return completed
  }

  private deletePending(job: PendingTaskboardJob): void {
    this.byJob.delete(job.job_id)
  }
}

// The ops topic is visible to authenticated peers. One published label for an unknown job and for a
// sender or binding mismatch prevents a job-ID liveness oracle. The local log keeps the detail.
const UNMATCHED_BINDING_REASONS: ReadonlySet<string> = new Set(['no_pending_run', 'job_sender_or_binding_mismatch'])

function publishedUnmatchedReason(reason: string): string {
  return UNMATCHED_BINDING_REASONS.has(reason) ? 'unmatched_reply' : reason
}

export type ReviewCommitAttestationFailure = 'review_commit_unattested' | 'review_commit_mismatch'

/**
 * G2-2 invariant on the pool route: a commit-bound review never counts on a tree that is not exactly
 * the pinned commit. The pool peer reads its own working directory, so the terminal reply message must
 * carry a top-level `commit_sha` (set by the peer runtime, not the model output) equal to the pinned
 * SHA: full length, hexadecimal compared without case. A record rebuilt from the run row (`unproven`)
 * needs the same attestation, because the row proves no route (G2-R2-1). A commitless review and a
 * tracked launch-route record (exact `@<sha>` worktree) are unchanged. A queue-route result never
 * comes here: it is not reply-tracked and the one-shot results path settles it. Returns null when
 * the reply may be a verdict.
 */
export function reviewCommitAttestationFailure(reply: Extract<CodexJobReply, { kind: 'completed' }>,
  pending: PendingTaskboardJob): ReviewCommitAttestationFailure | null {
  if (!pending.review_route || !pending.review_commit_sha) return null
  const attested = reply.msg.commit_sha
  if (typeof attested !== 'string' || attested === '') return 'review_commit_unattested'
  return pinnedReviewCommit(attested.toLowerCase()) && attested.toLowerCase() === pending.review_commit_sha.toLowerCase()
    ? null : 'review_commit_mismatch'
}

function replyMatchesPending(
  reply: Exclude<CodexJobReply, { kind: 'ignore' }>,
  pending: PendingTaskboardJob,
  attrs: Record<string, unknown>,
): boolean {
  if (reply.job_id !== pending.job_id) return false
  if (!pending.target || reply.from !== pending.target) return false
  if (pending.reply_binding === 'direct' && !directReplyBound(reply, pending, attrs)) return false
  const isReview = pending.review_request_id != null || pending.review_role_key != null || pending.review_commit_sha != null || pending.review_commitless === true
  const parsed = parseReviewJobId(reply.job_id)
  if (isReview && !parsed) return false
  if (pending.review_request_id != null && parsed?.requestId !== pending.review_request_id) return false
  if (isReview && pending.task_id != null && parsed?.taskId !== pending.task_id) return false
  if (pending.review_role_key && canonicalReviewRole(pending.review_role_key) !== pending.review_role_key) return false
  if (isReview && !pending.review_commit_sha && !pending.review_commitless) return false
  if (isReview && pending.thread_key !== expectedReviewThread(pending)) return false
  return true
}

/**
 * The 30a #738 binding of a direct delivery: the replier saw the dispatcher's envelope, so a corr
 * must equal it, a thread must equal the job thread, and an absent attribute needs the admitted
 * transport id. A forwarded or legacy record skips this check: a gateway echoes the forwarded
 * request id and omits the transport thread (06a #554, ticket 12603).
 */
function directReplyBound(
  reply: Exclude<CodexJobReply, { kind: 'ignore' }>,
  pending: PendingTaskboardJob,
  attrs: Record<string, unknown>,
): boolean {
  if (reply.corr != null && reply.corr !== pending.corr) return false
  if (reply.corr == null && (!pending.dispatch_admitted || !pending.corr)) return false
  const attrThread = stringValue(attrs.thread)
  if (pending.thread_key && attrThread != null && attrThread !== pending.thread_key) return false
  if (pending.thread_key && attrThread == null && (!pending.dispatch_admitted || !pending.corr || reply.corr !== pending.corr)) return false
  return true
}

/** A full commit object id: the only review binding that a direct pool peer accepts (G2-2). */
export function pinnedReviewCommit(sha: string | null | undefined): boolean {
  // Git object id formats (protocol invariants): 40 hex digits (SHA-1) or 64 (SHA-256). A length
  // between them is an abbreviation or noise, not a pinned commit.
  return typeof sha === 'string' && /^(?:[0-9a-f]{40}|[0-9a-f]{64})$/.test(sha)
}

function durableDispatchAdmitted(run: AgentRunRecord, jobId: string): boolean {
  const status = String(run.status ?? '').trim().toLowerCase()
  const role = canonicalReviewRole(stringValue(run.role))
  const isReview = numberOrNull(run.review_request_id) != null || role != null ||
    stringValue(run.review_commit_sha) != null || run.review_commitless === true
  if (!['spawning', 'running'].includes(status)) return false
  if (stringValue(run.dispatch_job_id) !== jobId) return false
  if (!stringValue(run.dispatch_message_id) || !stringValue(run.dispatch_thread_key) || !stringValue(run.dispatched_agent_id)) return false
  if (!isReview) return true
  if (numberOrNull(run.review_request_id) == null || !role) return false
  return Boolean(stringValue(run.review_commit_sha)) !== (run.review_commitless === true)
}

/**
 * Run-row statuses that record a dispatch already admitted and not yet resolved.
 *
 * `dispatching` is written before the transport call and is deliberately still redeliverable, so a
 * row left on it means "a dispatch was started here and never reported its outcome" — the exact
 * shape a crash between the intake `XADD` and the `spawning` PATCH leaves behind. `spawning` and
 * `running` are the build itself. Everything else on this dispatcher's vocabulary (`succeeded`,
 * `failed`, `preflight_failed`, a cancelled row) is terminal and releases the ticket.
 */
export const ONESHOT_LIVE_DISPATCH_STATUSES = ['dispatching', 'spawning', 'running'] as const

/**
 * Does the durable run row say a dispatch for this ticket is still live?
 *
 * The one-shot intake ledger answers "have I already queued this?" from process memory, which is
 * gone after a restart and never shared between replicas. The run row is the durable answer to the
 * same question, and it is the only one that can stop a fresh process from treating a redelivery as
 * a new build and moving the live build's await bound out from under it.
 *
 * @param run The run row this dispatch observed, if any.
 * @returns True for {@link ONESHOT_LIVE_DISPATCH_STATUSES}; false for a terminal row and for no
 *   row at all, which is what "provably resolved or never started" means here.
 */
export function runRowShowsLiveDispatch(run: AgentRunRecord | null | undefined): boolean {
  if (!run) return false
  const status = String(run.status ?? '').trim().toLowerCase()
  return (ONESHOT_LIVE_DISPATCH_STATUSES as readonly string[]).includes(status)
}

function expectedReviewThread(pending: PendingTaskboardJob): string | null {
  if (pending.task_id == null || pending.review_request_id == null || !pending.review_role_key) return null
  return `taskboard:task:${pending.task_id}:review:${safeId(pending.review_role_key)}:${pending.review_request_id}`
}

function safeReplyLogContext(reply: Exclude<CodexJobReply, { kind: 'ignore' }>): Record<string, string> {
  return {
    kind: reply.kind,
    job_id: safeId(reply.job_id),
    from: reply.from && TOKEN_RE.test(reply.from) ? reply.from : 'invalid',
  }
}

export function classifyCodexJobReply(content: string, attrs: Record<string, unknown> = {}): CodexJobReply {
  if (attrs.feed !== 'a2a' || attrs.kind !== 'direct' || attrs.type !== 'reply') return { kind: 'ignore', reason: 'not_a2a_reply' }
  let msg: Record<string, unknown>
  try {
    const parsed = JSON.parse(content)
    if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) return { kind: 'ignore', reason: 'bad_body' }
    msg = parsed as Record<string, unknown>
  } catch {
    return { kind: 'ignore', reason: 'bad_json' }
  }
  const job_id = stringValue(msg.job_id)
  if (!job_id) {
    const replyKind = CODEX_JOB_REPLY_SCHEMAS.get(msg.schema)
    return { kind: 'ignore', reason: 'missing_job_id', ...(replyKind ? { reply_kind: replyKind } : {}) }
  }
  const common = { job_id, corr: stringValue(attrs.corr) ?? undefined, from: stringValue(attrs.from) ?? undefined, msg }
  switch (msg.schema) {
    case 'codex.job.accepted.v1':
      return { kind: 'accepted', ...common }
    case 'codex.job.completed.v1':
      return {
        kind: 'completed',
        ...common,
        status: stringValue(msg.status) ?? undefined,
        output: codexCompletedOutputText(msg) ?? undefined,
        result_ref: stringValue(msg.result_ref) ?? undefined,
        output_preview: msg.output_preview === true,
      }
    case 'codex.job.failed.v1':
      return { kind: 'failed', ...common, error: stringValue(msg.error) ?? 'codex job failed' }
    case 'codex.job.rejected.v1':
      return {
        kind: 'rejected',
        ...common,
        reason: stringValue(msg.reason) ?? 'codex job rejected',
        detail: stringValue(msg.detail) ?? undefined,
      }
    default:
      return { kind: 'ignore', reason: 'not_codex_job_reply' }
  }
}

export function buildCodexReplyComment(
  reply: Exclude<CodexJobReply, { kind: 'ignore' | 'accepted' }>,
  job: PendingTaskboardJob,
  reviewWriteback?: TaskboardReviewWritebackResult,
): string {
  const lines = [
    `## Codex job ${reply.kind}`,
    '',
    `Job: ${reply.job_id}`,
    `Agent run: ${job.agent_run_id ?? '(unknown)'}`,
    `Gateway: ${(reply.from ?? job.target) || '(unknown)'}`,
    `Event: ${job.event_id}`,
    '',
  ]
  if (reply.kind === 'completed') {
    lines.push(`Status: ${reply.status ?? 'completed'}`, '')
    if (reply.output) lines.push(sanitizeUntrustedText(reply.output, 6000))
    if (reply.result_ref) {
      lines.push('', `Result ref: ${sanitizeUntrustedText(reply.result_ref, 512)}`)
      if (reply.output_preview) lines.push('Note: output was claim-checked; the text above is a preview.')
    }
    if (reviewWriteback) {
      lines.push('', 'Review verdict writeback:')
      if (reviewWriteback.action === 'submitted' || reviewWriteback.action === 'idempotent') {
        lines.push(`Status: ${reviewWriteback.action} ${reviewWriteback.verdict}`)
        if (reviewWriteback.review_id != null) lines.push(`Review ID: ${reviewWriteback.review_id}`)
      } else {
        lines.push(`Status: ${reviewWriteback.action}`)
        lines.push(`Reason: ${reviewWriteback.reason}`)
        if ('role' in reviewWriteback) lines.push(`Role: ${reviewWriteback.role}`)
        if ('status' in reviewWriteback && reviewWriteback.status != null) lines.push(`HTTP status: ${reviewWriteback.status}`)
      }
    }
  } else if (reply.kind === 'failed') {
    lines.push('Failure:', '', sanitizeUpstreamError(reply.error, 6000))
  } else {
    lines.push(`Rejected: ${sanitizeUpstreamError(reply.reason, 512)}`)
    if (reply.detail) lines.push('', sanitizeUpstreamError(reply.detail, 6000))
  }
  return lines.join('\n')
}

export function shouldDispatchTaskboardEvent(event: TaskboardEventEnvelope): boolean {
  if (event.schema !== TASKBOARD_EVENT_SCHEMA) return false
  if (event.event_type === TASK_REVIEW_REQUESTED_EVENT_TYPE) return reviewRequestId(event) != null
  if (event.event_type !== TASK_STATUS_CHANGED_EVENT_TYPE) return false
  const payload = payloadRecord(event)
  return normalizeStatus(payload.to_status) === 'in progress' && normalizeStatus(payload.from_status) !== 'in progress'
}

export function targetAgentForEvent(event: TaskboardEventEnvelope, defaultAgentId = DEFAULT_AGENT_ID): string | null {
  if (event.event_type === TASK_REVIEW_REQUESTED_EVENT_TYPE) {
    const review = reviewRequestPayload(event)
    const payload = payloadRecord(event)
    const role = reviewRoleKey(event)
    if (!role) return null
    const explicit = stringValue(review.reviewer_agent_id) ?? stringValue(review.agent_id) ?? stringValue(payload.reviewer_agent_id) ?? stringValue(payload.target_agent_id)
    const roleTarget = role ? process.env[`TASKBOARD_DISPATCH_REVIEW_AGENT_ID_${reviewRoleEnvSuffix(role)}`]?.trim().toLowerCase() : ''
    // Event payloads are not deployment authority. A concrete event target may pass through only
    // when it matches the operator-configured target; aliases/placeholders always resolve through
    // the canonical role env. This prevents an arbitrary event identity from steering a review.
    if (roleTarget && TOKEN_RE.test(roleTarget)) {
      if (!explicit || canonicalReviewRole(explicit) === role || explicit.trim().toLowerCase() === roleTarget) return roleTarget
      return null
    }
    return null
  }
  const task = taskPayload(event)
  const agentId = stringValue(task.agent_id)
  if (agentId && TOKEN_RE.test(agentId)) return agentId
  const fallback = defaultAgentId.trim().toLowerCase()
  return TOKEN_RE.test(fallback) ? fallback : DEFAULT_AGENT_ID
}

export function buildCodexJobRequest(
  input: TaskboardEventEnvelope | TaskboardDispatch,
  opts: {
    agentRunId?: number
    cwd?: string
    sandbox?: string
    approvalPolicy?: string
    taskboardUrl?: string
    maxPrimaryUsedPercent?: number
    replyTo?: string
    launchWorktree?: string
    securityReviewProgram?: string
  } = {},
): CodexJobRequest {
  const event = 'event' in input ? input.event : input
  const route = 'event' in input ? { action: 'dispatch' as const, dispatch: input } : routeTaskboardEvent(input)
  const dispatch = route.action === 'dispatch' ? route.dispatch : null
  const taskId = event.scope.task_id
  const fireGeneration = event.idempotency.fire_generation
  const reviewRequest = reviewRequestId(event)
  const reviewerModel = reviewerModelForEvent(event)
  const reviewerEndpoint = reviewerEndpointForEvent(event)
  const reviewerProfile = reviewerProfileForEvent(event)
  const commitBinding = event.event_type === TASK_REVIEW_REQUESTED_EVENT_TYPE ? reviewCommitBinding(event) : null
  const job_id = jobIdForEvent(event)
  const taskboardUrl = opts.taskboardUrl ?? event.source.taskboard_url
  const task = taskPayload(event)
  const reviewProgram = opts.securityReviewProgram ?? process.env.TASKBOARD_DISPATCH_SECURITY_REVIEW_PROGRAM
  const selectedSecurityReview = event.event_type === TASK_REVIEW_REQUESTED_EVENT_TYPE && reviewRoleKey(event) === 'security-auditor'
    && reviewProgram === 'daybreakBlue' && dispatch?.target_agent_id === process.env[`TASKBOARD_DISPATCH_REVIEW_AGENT_ID_${reviewRoleEnvSuffix('security-auditor')}`]?.trim().toLowerCase()
  if (reviewProgram && reviewProgram !== 'daybreakBlue') throw new Error('taskboard_security_review_program_invalid')
  const taskContext = {
    taskboard_url: taskboardUrl,
    task_id: taskId,
    ...(opts.agentRunId != null ? { agent_run_id: opts.agentRunId } : {}),
    event_id: event.event_id,
    event_type: event.event_type,
    fire_generation: fireGeneration,
    ...(reviewRequest != null ? { review_request_id: reviewRequest } : {}),
    ...(reviewRoleKey(event) ? { review_role_key: reviewRoleKey(event) } : {}),
    ...(reviewCommitSha(event) ? { review_commit_sha: reviewCommitSha(event) } : {}),
    ...(commitBinding?.kind === 'commitless' ? { review_commitless: true } : {}),
    ...(reviewerProfile ? {
      reviewer_profile_role: reviewerProfile.role,
      reviewer_profile_id: reviewerProfile.profile_id,
      reviewer_profile_required: true,
    } : {}),
    ...(reviewerModel ? { reviewer_model: reviewerModel } : {}),
    ...(reviewerEndpoint ? { reviewer_endpoint_id: reviewerEndpoint } : {}),
    title: stringValue(task.title),
    agent_id: stringValue(task.agent_id) ?? dispatch?.target_agent_id,
  }
  const cwd = opts.cwd?.trim()
  const launchWorktree = opts.launchWorktree?.trim()
  if (!cwd && !launchWorktree) throw new Error('taskboard_dispatch_cwd_required')
  return {
    schema: 'codex.job.request.v1',
    job_id,
    thread_key: threadKeyForEvent(event),
    ...(opts.replyTo ? { reply_to: opts.replyTo } : {}),
    input: [{ type: 'text', text: buildTaskPrompt(event, { agentRunId: opts.agentRunId, taskboardUrl }) }],
    sandbox: selectedSecurityReview ? 'read-only' : normalizeTaskboardCodexSandbox(opts.sandbox ?? process.env.TASKBOARD_DISPATCH_CODEX_SANDBOX),
    approval_policy: opts.approvalPolicy ?? process.env.TASKBOARD_DISPATCH_CODEX_APPROVAL_POLICY ?? 'never',
    ...(cwd ? { cwd } : {}),
    ...(launchWorktree ? { launch_worktree: launchWorktree } : {}),
    budget_policy: { max_primary_used_percent: opts.maxPrimaryUsedPercent ?? 99 },
    task_id: taskId,
    ...(opts.agentRunId != null ? { agent_run_id: opts.agentRunId } : {}),
    event_id: event.event_id,
    ...(reviewerModel ? { model: reviewerModel } : {}),
    ...(reviewerEndpoint ? { endpoint_id: reviewerEndpoint } : {}),
    ...(taskboardUrl ? { taskboard_url: taskboardUrl } : {}),
    ...(selectedSecurityReview ? { security_review: { purpose: 'internal-security-review' as const, program: 'daybreakBlue' as const } } : {}),
    task_context: taskContext,
    taskboard: {
      task_id: taskId,
      ...(opts.agentRunId != null ? { agent_run_id: opts.agentRunId } : {}),
      event_id: event.event_id,
      ...(taskboardUrl ? { taskboard_url: taskboardUrl } : {}),
    },
  }
}

export async function processTaskboardEvent(
  event: TaskboardEventEnvelope,
  deps: ProcessTaskboardEventDeps,
  opts: ProcessTaskboardEventOpts = {},
): Promise<ProcessTaskboardEventResult> {
  const key = event.idempotency?.event_id || event.event_id
  if (deps.idempotency && await deps.idempotency.has(key)) {
    return { action: 'ignored', reason: 'duplicate', event_id: event.event_id }
  }
  // Claim the immutable request before consulting live capacity or queue policy.
  const reviewRun = event.event_type === TASK_REVIEW_REQUESTED_EVENT_TYPE && deps.reviewRouting && deps.runs
    ? await deps.runs.createOrReuse(event, reviewRoleKey(event) ?? 'review') : undefined
  if (reviewRun) {
    const target = String(reviewRun.dispatched_agent_id ?? reviewRoleKey(event) ?? 'review')
    let rejected = reviewRun.status === 'endpoint_failed' && reviewRun.failure_class === 'endpoint_invalid_response'
      && /^(budget-shed|capacity-unavailable)(?::|$)/.test(String(reviewRun.failure_detail ?? ''))
    if (['spawning', 'running'].includes(String(reviewRun.status))) {
      const admission = await deps.reviewAdmission?.(target, String(reviewRun.dispatch_job_id ?? jobIdForEvent(event)),
        String(reviewRun.dispatch_thread_key ?? threadKeyForEvent(event)), stringValue(reviewRun.dispatch_message_id) ?? undefined)
      rejected = admission?.kind === 'unavailable'
      if (!rejected) {
        if (admission?.kind !== 'accepted') return reviewRouteFailure(event, deps, 'review_admission_unknown', true)
        return {action:'ignored', reason:'duplicate', event_id:event.event_id}
      }
    }
    if (rejected) return await routeReviewRequest(event,deps,key) ?? reviewRouteFailure(event,deps,'review_fallback_unconfigured',true)
    if (reviewRun.dispatch_claim_allowed === false || reviewRun.status === 'succeeded') {
      if (reviewRun.dispatch_claim_retryable) return reviewRouteFailure(event,deps,'review_claim_busy',true)
      return {action:'ignored',reason:'claim_not_dispatchable',event_id:event.event_id,claim_disposition:String(reviewRun.dispatch_claim_disposition ?? 'settled')}
    }
  }
  let selectedReviewTarget: string | undefined
  if (event.event_type === TASK_REVIEW_REQUESTED_EVENT_TYPE && deps.reviewRouting) {
    try { selectedReviewTarget = await deps.reviewRouting.peer?.(event) ?? undefined }
    catch { return reviewRouteFailure(event, deps, "review_pool_unavailable", true) }
    const routed = selectedReviewTarget ? null : await routeReviewRequest(event, deps, key)
    if (!selectedReviewTarget && routed) return routed
    if (!selectedReviewTarget && !routed && deps.reviewRouting.peer) return reviewRouteFailure(event,deps,'review_peer_unavailable',true)
  }
  const route = routeTaskboardEvent(event, {reviewTarget: selectedReviewTarget})
  if (route.action === 'observe' && (route.reason === 'review_target_unconfigured' || route.reason === 'review_commit_unbound')) {
    const role = reviewRoleKey(event) ?? 'unknown'
    const failureClass = route.reason
    const failureTarget = route.reason === 'review_target_unconfigured'
      ? `unconfigured-${safeId(role)}`
      : `unbound-commit-${safeId(role)}`
    const run = deps.runs ? await deps.runs.createOrReuse(event, failureTarget).catch(() => null) : null
    const alreadyRecorded = run?.status === 'preflight_failed' && run.failure_class === failureClass
    if (run?.id && deps.runs?.update) {
      await deps.runs.update(run.id, {
        status: 'preflight_failed',
        failure_class: failureClass,
        failure_detail: failureClass === 'review_target_unconfigured'
          ? `No operator-configured reviewer target for canonical role ${role}`
          : `Review request ${reviewRequestId(event) ?? '(unknown)'} has neither an immutable request commit nor an explicit commitless marker`,
      }).catch(() => {})
    }
    if (!alreadyRecorded && event.scope.task_id != null && deps.runs?.postComment) {
      await deps.runs.postComment(
        event.scope.task_id,
        'taskboard-dispatcher',
        buildReviewDispatchFailureComment(event, role, failureClass),
      ).catch(() => {})
    }
    // Do not mark the idempotency key: the NAK/replay must remain actionable after configuration
    // is repaired. Agent-run reuse keeps the durable signal stable across redelivery.
    return {
      action: 'dispatch_failed',
      event_id: event.event_id,
      target: failureTarget,
      job_id: jobIdForEvent(event),
      ...(run?.id != null ? { agent_run_id: run.id } : {}),
      error: failureClass,
    }
  }
  if (route.action === 'observe' && route.reason === 'already_in_progress') {
    if (event.scope.task_id != null && deps.runs?.postComment) {
      await deps.runs.postComment(event.scope.task_id, 'taskboard-dispatcher',
        'Ticket already in progress; move to Backlog then In Progress to re-dispatch.')
    }
    if (deps.idempotency) await deps.idempotency.mark(key)
    return { action: 'ignored', reason: 'already_in_progress', event_id: event.event_id }
  }
  if (route.action === 'observe' && route.reason !== 'status_not_in_progress') {
    if (deps.idempotency) await deps.idempotency.mark(key)
    if (route.reason === 'self_development' || route.reason === 'unsupported_development_mode') {
      return { action: 'ignored', reason: route.reason, event_id: event.event_id }
    }
    return { action: 'ignored', reason: 'unsupported_event', event_id: event.event_id }
  }
  if (route.action === 'observe') {
    if (deps.idempotency) await deps.idempotency.mark(key)
    return { action: 'ignored', reason: 'not_in_progress', event_id: event.event_id }
  }

  const target = route.dispatch.target_agent_id
  const run = reviewRun ?? (deps.runs ? await deps.runs.createOrReuse(event, target) : null)
  // The atomic claim is authoritative about whether this process may dispatch. It refuses
  // for an already-dispatched run, a superseded fire generation, a duplicate trigger event and a
  // settled terminal record. Honour it before any local heuristic: the claim saw the row inside a
  // write transaction, the status snapshot below did not.
  if (run && run.dispatch_claim_allowed === false) {
    const disposition = String(run.dispatch_claim_disposition ?? 'unknown')
    if (run.dispatch_claim_retryable === true) {
      // A live lease on a still-queued run: some claimant owns this fire right now. Not settled,
      // so the message must come back rather than be acked away.
      return {
        action: 'dispatch_failed',
        event_id: event.event_id,
        target,
        job_id: jobIdForEvent(event),
        ...(run.id != null ? { agent_run_id: Number(run.id) } : {}),
        error: `agent_run_claim_${disposition}`,
      }
    }
    if (deps.idempotency) await deps.idempotency.mark(key)
    return { action: 'ignored', reason: 'claim_not_dispatchable', event_id: event.event_id, claim_disposition: disposition }
  }
  // Durable agent-run state is the replay guard across process restarts. Only states proving that
  // transport admission happened (spawning/running/succeeded) suppress redelivery. A stale
  // `dispatching` row may have been written before the process crashed or send failed, so it remains
  // retryable; the receiver also gets the stable request-bound job id.
  if (run && ['spawning', 'running', 'succeeded'].includes(String(run.status ?? '').toLowerCase())) {
    if (deps.idempotency) await deps.idempotency.mark(key)
    return { action: 'ignored', reason: 'duplicate', event_id: event.event_id }
  }
  // Inspect current backend state, not the old event snapshot, before either delivery path.
  if (event.event_type === TASK_STATUS_CHANGED_EVENT_TYPE) {
    let failure: string | null = null
    try {
      if (deps.runs?.getTaskBlockingStatus && event.scope.task_id != null) {
        if (await deps.runs.getTaskBlockingStatus(event.scope.task_id)) failure = 'unresolved_blocked_by'
      } else if (deploymentContractRequired(process.env)) failure = 'dependency_preflight_unconfigured'
      else if (route.dispatch.task.is_blocked === true) failure = 'unresolved_blocked_by'
    } catch { failure = 'dependency_preflight_unavailable' }
    if (!failure && !isOneshotQueueDispatch(event)) {
      failure = oneshotTaskPersonaIssue(route.dispatch.task)
    }
    if (failure) {
      if (run?.id && deps.runs?.update) await deps.runs.update(run.id, {
        status: 'preflight_failed', failure_class: failure, failure_detail: failure,
      })
      return { action: 'dispatch_failed', event_id: event.event_id, target, job_id: jobIdForEvent(event),
        ...(run?.id ? { agent_run_id: run.id } : {}), error: failure }
    }
  }
  if (run?.id && deps.runs?.update) {
    // Not swallowed: this is the first fenced write after the claim, so a failure here means we do
    // not own the run. Dispatching anyway would launch a worker against a run another claimant owns.
    try {
      await deps.runs.update(run.id, dispatchingRunPatch(event))
    } catch (e) {
      return {
        action: 'dispatch_failed',
        event_id: event.event_id,
        target,
        job_id: jobIdForEvent(event),
        agent_run_id: run.id,
        error: classifyAgentRunUpdateError(e),
      }
    }
  }
  // In Progress can be handed to the fleet one-shot queue instead of a brokered Codex
  // peer. Only the status transition is rerouted; review requests keep the launch path.
  if (isOneshotQueueDispatch(event)) {
    return await dispatchOneshotIntake({
      event,
      deps,
      target,
      run,
      idempotencyKey: key,
      taskboardUrl: opts.taskboardUrl ?? process.env.TASKBOARD_URL ?? event.source.taskboard_url ?? undefined,
    })
  }

  const resolvedCwd = selectedReviewTarget && reviewCommitBinding(event).kind === 'commit' && !pinnedReviewCommit(reviewCommitSha(event))
    ? { ok: false as const, error: 'review_commit_sha_not_pinned' }
    : await resolveDispatchCwd(route.dispatch, {
      cwd: opts.defaultCwd ?? process.env.TASKBOARD_DISPATCH_DEFAULT_CWD,
      taskboardUrl: opts.taskboardUrl ?? process.env.TASKBOARD_URL ?? event.source.taskboard_url,
      resolveRepo: opts.resolveRepo,
      repoResolver: opts.repoResolver,
      ...(deps.httpDeadlineMs ? { httpDeadlineMs: deps.httpDeadlineMs } : {}),
      poolReviewPeer: Boolean(selectedReviewTarget),
    })
  if (!resolvedCwd.ok) {
    if (run?.id && deps.runs?.update) {
      await deps.runs.update(run.id, {
        status: 'preflight_failed',
        failure_class: resolvedCwd.error,
        failure_detail: resolvedCwd.detail ? sanitizeUntrustedText(safeFailureDetail(resolvedCwd.detail), 1500) : resolvedCwd.error,
      }).catch(() => {})
    }
    return {
      action: 'dispatch_failed',
      event_id: event.event_id,
      target,
      job_id: jobIdForEvent(event),
      ...(run?.id != null ? { agent_run_id: run.id } : {}),
      error: resolvedCwd.error,
    }
  }

  const job = buildCodexJobRequest(route.dispatch, {
    agentRunId: run?.id,
    cwd: resolvedCwd.cwd,
    launchWorktree: resolvedCwd.launchWorktree,
    taskboardUrl: opts.taskboardUrl ?? process.env.TASKBOARD_URL ?? event.source.taskboard_url,
    maxPrimaryUsedPercent: opts.maxPrimaryUsedPercent,
    replyTo: opts.replyTo ?? DEFAULT_DISPATCHER_REPLY_TO,
  })

  let sent: CodexJobSendResult
  try {
    sent = await (selectedReviewTarget ? deps.reviewSender ?? deps.sender : deps.sender).send(target, job)
  } catch {
    sent = { ok: false, error: 'endpoint_transport_drop' }
  }
  if (!sent.ok) {
    if (run?.id && deps.runs?.update) {
      const failureClass = classifyDispatchError(sent.error)
      await deps.runs.update(run.id, {
        status: 'preflight_failed',
        failure_class: failureClass,
        failure_detail: sanitizeUpstreamError(sent.error ?? 'a2a_send failed', 1500),
      }).catch(() => {})
    }
    return {
      action: 'dispatch_failed',
      event_id: event.event_id,
      target,
      job_id: job.job_id,
      ...(run?.id != null ? { agent_run_id: run.id } : {}),
      error: classifyDispatchError(sent.error),
    }
  }

  const finalTarget = sent.target_agent_id ?? target
  if (run?.id && deps.runs?.update) {
    try {
      await deps.runs.update(run.id, {
        status: 'spawning',
        session_id: job.job_id,
        dispatch_job_id: job.job_id,
        dispatch_thread_key: job.thread_key,
        ...(sent.id ? { dispatch_message_id: sent.id } : {}),
        dispatched_agent_id: finalTarget,
      })
    } catch {
      return {
        action: 'dispatch_failed', event_id: event.event_id, target: finalTarget, job_id: job.job_id,
        agent_run_id: run.id, error: 'dispatch_state_persist_failed',
      }
    }
  }
  const sentResult: ProcessTaskboardEventResult = {
    action: 'sent',
    event_id: event.event_id,
    target: finalTarget,
    job_id: job.job_id,
    ...(run?.id != null ? { agent_run_id: run.id } : {}),
    ...(sent.id ? { message_id: sent.id } : {}),
    ...(run?.id != null && deps.runs?.update ? { dispatch_admitted: true as const } : {}),
    ...(sent.reply_binding ? { reply_binding: sent.reply_binding } : {}),
    ...(selectedReviewTarget ? { review_route: 'pool' as const } : {}),
  }
  if (event.event_type === TASK_REVIEW_REQUESTED_EVENT_TYPE && selectedReviewTarget && deps.reviewAdmission) {
    const early = pendingJobForSentResult(event, sentResult)
    if (early) deps.trackSent?.(early)
    const admission = await deps.reviewAdmission(finalTarget,job.job_id,job.thread_key,sent.id)
    if (admission.kind === 'unavailable') return await routeReviewRequest(event,deps,key) ?? reviewRouteFailure(event,deps,'review_fallback_unconfigured',true)
    if (admission.kind === 'unknown') return reviewRouteFailure(event,deps,'review_admission_unknown',true)
  }
  if (deps.idempotency) await deps.idempotency.mark(key)
  return sentResult
}

/** How many times a one-shot bookkeeping run-row update is attempted before giving up. */
export const ONESHOT_RUN_ROW_UPDATE_ATTEMPTS = 3
/** Delay between attempts of a one-shot bookkeeping run-row update, in ms. */
export const ONESHOT_RUN_ROW_UPDATE_RETRY_DELAY_MS = 300

/**
 * Apply a one-shot bookkeeping run-row update with bounded retries and a logged final failure.
 *
 * The intake entry is the durable artifact, so neither caller may let a row failure NAK the event
 * into a second ticket comment. But the failure must not be swallowed either, and since #12024 r12
 * the reason it must not be has to be read against the row set the settle actually consults. A row
 * left on `dispatching` is still redeliverable — `dispatching` is deliberately outside the
 * redelivery suppression list and inside {@link ONESHOT_LIVE_DISPATCH_STATUSES} — and
 * `findActiveRun` now reaches it too, so a later result DOES find it. Reaching it is not writing
 * it: the row carries the four-field correlation tuple from the `dispatching` PATCH onward as a
 * placeholder (`oneshot:pending:<job id>` / `oneshot-queue:pending`) that the `spawning` PATCH
 * would complete, but the server refuses claim/recover on a `dispatching` status, so a row left
 * there can be neither fenced nor recovered by any process, and the only settlement it ever gets
 * is the non-retryable one — the result comment posted once, the entry ACKed, and the row left
 * for the operator under
 * `oneshot_result_run_settle_unrecoverable` / `oneshot_await_run_settle_unrecoverable`. Every later
 * event for the ticket still re-enters the dispatch path against that orphan, which is why the
 * failure has to be diagnosable. A transient taskboard 5xx is the common cause, so retry briefly;
 * if it persists, log the run id, ticket id and the classified error.
 */
/**
 * Prefix of a `dispatch_message_id` that names no intake entry yet.
 *
 * The one-shot intake entry id is minted by the queue's `XADD`, so it does not exist at the
 * moment this dispatcher fences the run row. The row still has to carry a complete
 * claim/recover correlation tuple from that first fenced write onward, because that is the
 * earliest point a restart can strand it. The placeholder is what makes the tuple complete
 * without pretending an intake happened: {@link oneshotIntakeEntryId} reads it back as "no
 * intake named", so the generation guard and the ledger's compare-and-clear treat the row
 * exactly the way they treat a row that never got the tuple at all.
 */
export const ONESHOT_PENDING_INTAKE_PREFIX = 'oneshot:pending:'
/** `dispatched_agent_id` for a one-shot dispatch whose intake spec has not been pushed yet. */
export const ONESHOT_PENDING_DISPATCHED_AGENT = 'oneshot-queue:pending'

/** The pending-intake placeholder for one dispatch job. */
export function oneshotPendingIntakeId(jobId: string): string {
  return `${ONESHOT_PENDING_INTAKE_PREFIX}${jobId}`
}

/**
 * The intake entry id a run row actually names, or null when it names none.
 *
 * Both the settle-generation guard (`compareOneshotStreamIds`) and the intake ledger's
 * compare-and-clear read this value. A placeholder must never reach either of them as if it were
 * a real entry id: the guard would compare a non-stream id and order nothing, while the release
 * would compare-and-clear against an id no intake ever had and silently skip releasing the real
 * one -- which is the documented re-move retry, dead until a restart.
 *
 * @param value The row's `dispatch_message_id` (or `session_id`).
 * @returns The value when it names a real intake, null when empty or still the placeholder.
 */
export function oneshotIntakeEntryId(value: unknown): string | null {
  const raw = exactString(value)
  if (!raw || raw.startsWith(ONESHOT_PENDING_INTAKE_PREFIX)) return null
  return raw
}

/** The `dispatched_agent_id` a one-shot run row carries, once the endpoint is known. */
export function oneshotDispatchedAgentId(endpoint?: string | null): string {
  const trimmed = exactString(endpoint)
  return trimmed ? `oneshot-queue:${trimmed}` : ONESHOT_PENDING_DISPATCHED_AGENT
}

/**
 * The correlation tuple `POST /api/agent-runs/{id}/claim/recover` demands of a one-shot run.
 *
 * Recovery is the only way a process that did not make the claim can write the row, and the
 * server refuses it outright when any of the four fields is missing. So every fenced write a
 * one-shot dispatch makes carries all four: the intake entry id once it exists, the pending
 * placeholder until then.
 *
 * @param event The In-Progress event being dispatched.
 * @param intakeEntryId The intake entry id once the queue has returned one.
 * @param endpoint The queue endpoint once the spec exists.
 * @returns The four correlation fields, none of them null.
 */
export function oneshotRecoveryTuple(
  event: TaskboardEventEnvelope,
  intakeEntryId?: string | null,
  endpoint?: string | null,
): {
  dispatch_job_id: string
  dispatch_thread_key: string
  dispatch_message_id: string
  dispatched_agent_id: string
} {
  const jobId = jobIdForEvent(event)
  return {
    dispatch_job_id: jobId,
    dispatch_thread_key: threadKeyForEvent(event),
    dispatch_message_id: oneshotIntakeEntryId(intakeEntryId) ?? oneshotPendingIntakeId(jobId),
    dispatched_agent_id: oneshotDispatchedAgentId(endpoint),
  }
}

/**
 * Whether this event is routed to the fleet one-shot queue by the current environment.
 *
 * Extracted because two writes have to agree on the answer: the routing decision itself and the
 * `dispatching` PATCH that carries the one-shot recovery tuple. Drift between them is a row
 * that looks like a one-shot run and is not, or the reverse.
 */
function isOneshotQueueDispatch(event: TaskboardEventEnvelope): boolean {
  return event.event_type === TASK_STATUS_CHANGED_EVENT_TYPE
    && normalizeDispatchDelivery(process.env.TASKBOARD_DISPATCH_DELIVERY) === 'oneshot-queue'
}

/**
 * The first fenced write after a claim.
 *
 * The claim records job/thread identity. This write records intent only. The subsequent
 * spawning write records the accepted intake message and receiver atomically with admission.
 * A pre-admission crash retains a dispatching row without admission evidence; claim/recover
 * must refuse that row rather than treating a placeholder as an accepted transport message.
 */
export function dispatchingRunPatch(_event: TaskboardEventEnvelope): Record<string, unknown> {
  // The claim already records the stable job/thread identifiers. The backend permits
  // message/receiver admission evidence only with spawning/running, after transport accepts it.
  return { status: 'dispatching' }
}

async function updateOneshotRunRow(args: {
  log?: (message: string) => void
  update: (runId: number, fields: Record<string, unknown>) => Promise<void>
  runId: number
  taskId: number | null
  kind: 'spawning' | 'preflight_failed'
  fields: Record<string, unknown>
}): Promise<boolean> {
  const { log, update, runId, taskId, kind, fields } = args
  for (let attempt = 1; attempt <= ONESHOT_RUN_ROW_UPDATE_ATTEMPTS; attempt += 1) {
    try {
      await update(runId, fields)
      return true
    } catch (e) {
      const detail = `run=${runId} task=${taskId ?? 'unknown'} kind=${kind} attempt=${attempt} error=${classifyAgentRunUpdateError(e)}`
      if (attempt < ONESHOT_RUN_ROW_UPDATE_ATTEMPTS) log?.(`oneshot_run_row_update_retrying ${detail}`)
      else log?.(`oneshot_run_row_update_failed ${detail}`)
    }
    await new Promise((resolve) => setTimeout(resolve, ONESHOT_RUN_ROW_UPDATE_RETRY_DELAY_MS))
  }
  return false
}

/**
 * Hand one In-Progress ticket to the fleet one-shot queue.
 *
 * Exactly one intake spec is produced per ticket WHILE THE BUILD IS LIVE: `OneshotIntakeClient`
 * keys on `taskboard:<task_id>` locally and the queue dedupes on the same key, so a repeated
 * event or a re-move during a live build starts nothing new. The queue RELEASES that claim when
 * the job reaches a terminal state, so a re-move AFTER a terminal result does start a second
 * build — that is the intended retry path, not a dedupe failure, and the intake comment says so.
 * The intake id is then commented on the ticket.
 *
 * Ordering is deliberate. The comment is written BEFORE the agent run moves to `spawning`: a
 * failed comment must stay retryable, and `dispatching` is the one run state the redelivery path
 * still accepts. A failed comment therefore does NOT mark the run `preflight_failed` — the job is
 * genuinely queued, and recording it as failed would be a lie that also settles the run.
 *
 * A preflight failure is the opposite case and MUST be visible: nothing was queued, so no
 * `oneshot:results` entry will ever arrive to tell anyone, and the ticket would sit In Progress in
 * silence until the JetStream delivery budget dropped the event. So the terminal preflight path
 * comments the reason first and only then records `preflight_failed` — and it skips the comment
 * when the run row already carries this exact failure class, which is the redelivery guard.
 */
async function dispatchOneshotIntake(args: {
  event: TaskboardEventEnvelope
  deps: ProcessTaskboardEventDeps
  target: string
  run: AgentRunRecord | null
  idempotencyKey: string
  taskboardUrl?: string
}): Promise<ProcessTaskboardEventResult> {
  const { event, deps, target, run } = args
  const jobId = jobIdForEvent(event)
  const taskId = event.scope.task_id
  const failed = (error: string): ProcessTaskboardEventResult => ({
    action: 'dispatch_failed',
    event_id: event.event_id,
    target,
    job_id: jobId,
    ...(run?.id != null ? { agent_run_id: run.id } : {}),
    error,
  })
  /**
   * Terminal preflight failure: nothing reached the queue, so nothing else will ever speak for it.
   *
   * Comment first, then record the run. If the comment itself failed the run row is deliberately
   * left alone, so the redelivery is not silenced by the "already recorded" guard and the operator
   * still gets told. The event naks either way.
   */
  const preflightFailed = async (error: string, detail?: unknown): Promise<ProcessTaskboardEventResult> => {
    const alreadyRecorded = run?.status === 'preflight_failed' && run.failure_class === error
    let commentSettled = true
    if (!alreadyRecorded && taskId != null && deps.runs?.postComment) {
      try {
        await deps.runs.postComment(taskId, ONESHOT_REQUESTER, oneshotIntakeFailureComment({
          taskId,
          eventId: event.event_id,
          error,
          detail,
        }))
      } catch {
        commentSettled = false
      }
    }
    if (commentSettled && run?.id && deps.runs?.update) {
      await updateOneshotRunRow({
        log: deps.log,
        update: deps.runs.update.bind(deps.runs),
        runId: run.id,
        taskId,
        kind: 'preflight_failed',
        fields: {
          status: 'preflight_failed',
          failure_class: error,
          failure_detail: detail === undefined ? error : sanitizeUntrustedText(safeFailureDetail(detail), 1500),
        },
      })
    }
    return failed(error)
  }
  if (!deps.oneshot) return await preflightFailed('oneshot_intake_unconfigured')

  const task = taskPayload(event)
  const submitted = await deps.oneshot.submit({
    taskId,
    projectId: event.scope.project_id,
    epicId: event.scope.epic_id,
    eventId: event.event_id,
    title: stringValue(task.title),
    description: stringValue(task.description),
    ...(args.taskboardUrl ? { taskboardUrl: args.taskboardUrl } : {}),
    task,
  }).catch(() => null)
  // A failed Redis response can follow durable acceptance. Retain the event and claim
  // for receipt reconciliation; recording a terminal preflight failure would hide live work.
  if (!submitted) return failed('oneshot_intake_failed')
  if (!submitted.ok) {
    if ((ONESHOT_INTAKE_RETRYABLE_ERRORS as readonly string[]).includes(submitted.error)) return failed(submitted.error)
    return await preflightFailed(submitted.error, submitted.detail)
  }

  // Arm the "awaiting a result" timer BEFORE the comment: the intake entry is already durable, so
  // a comment failure must still leave the ticket bounded. A registration failure is logged and
  // never changes the dispatch — the build is queued either way.
  // `duplicate` is the line between "the same build is still running" and "a new build was armed".
  // Only the latter may move the await deadline, and only the latter releases the previous episode's
  // timeout-notice marker: a new build that dies without answering has to be able to say so.
  //
  // #12024 r11 SA finding (LOW): `submitted.duplicate` is decided by the intake ledger, which is
  // per-process. A redelivery handled by a fresh process reads `duplicate: false` for a ticket that
  // already has a build in flight, and that guess used to retire the live generation's await and
  // re-anchor the bound 510 minutes forward, on a ticket where the queue's own durable
  // idempotency claim drops the intake and no new build exists at all. "New build" is therefore
  // taken from durable state, not from the ledger alone: the run row this dispatch observed. Only a
  // row that is terminal or absent proves the previous generation is over; `dispatching`, `spawning`
  // and `running` mean a dispatch is admitted and unresolved, so the await falls back to `ZADD NX`
  // with no retire — the live bound stays where the live dispatch put it.
  const liveDispatch = runRowShowsLiveDispatch(run)
  const newBuild = submitted.duplicate !== true && !liveDispatch
  if (liveDispatch && submitted.duplicate !== true) {
    deps.log?.(`oneshot_new_build_unproven task=${taskId} run_status=${String(run?.status ?? '').trim().toLowerCase() || 'unknown'}`
      + ` intake=${submitted.id} reason=run_row_shows_live_dispatch`)
  }
  if (taskId != null && deps.oneshotAwait) {
    try {
      // `submitted.id` is the intake entry id of the build this dispatch is waiting on — the new
      // one when one was pushed, the still-outstanding one when the ledger collapsed the event to a
      // duplicate. It is what scopes the await to a generation instead of to the ticket.
      await deps.oneshotAwait.track({ taskId, intakeEntryId: submitted.id, newBuild })
    } catch (error) {
      deps.log?.(`oneshot_await_track_failed task=${taskId} error=${error instanceof Error ? error.message : 'unknown'}`)
    }
  }
  if (taskId != null && newBuild && deps.oneshotNotices) {
    try {
      await deps.oneshotNotices.clear(taskId)
    } catch (error) {
      // Never fatal to the dispatch: a marker that will not clear costs the next episode its
      // comment, which is the pre-existing behaviour, not a lost build.
      deps.log?.(`oneshot_timeout_notice_clear_failed task=${taskId} error=${error instanceof Error ? error.message : 'unknown'}`)
    }
  }

  if (taskId != null && deps.runs?.postComment) {
    try {
      await deps.runs.postComment(taskId, ONESHOT_REQUESTER, await oneshotIntakeComment(
        submitted.spec,
        submitted.id,
        // Tell the ticket what the durable record says. A fresh process whose ledger died with the
        // previous dispatcher pushes an intake the queue drops on its still-held claim; commenting
        // "Queued for the one-shot build queue" there promises a build that will never start.
        submitted.spec?.thread_key
          ? submitted.spec.thread_key !== `taskboard:${taskId}:${event.event_id}`
          : submitted.duplicate === true || liveDispatch,
        { promptTruncated: submitted.promptTruncated === true, promptNote: submitted.promptNote,
          runtimeConfig: deps.oneshotRuntimeConfig === undefined
            ? taskboardRuntimeConfigResolver(process.env)
            : deps.oneshotRuntimeConfig },
      ), undefined, `oneshot-intake:${event.event_id}:${submitted.id}`)
    } catch {
      return failed('oneshot_intake_comment_failed')
    }
  }
  // Admission succeeds only after the fenced run names the durable intake. Atomic Redis
  // receipts keep retries on the accepted generation. Server comment idempotency is also
  // required to close the separate comment-response crash gap.
  if (run?.id && deps.runs?.update) {
    const persisted = await updateOneshotRunRow({
      log: deps.log,
      update: deps.runs.update.bind(deps.runs),
      runId: run.id,
      taskId,
      kind: 'spawning',
      fields: {
        status: 'spawning',
        session_id: submitted.id,
        // The intake entry id IS the result's message id. Writing it here replaces the pending
        // placeholder the `dispatching` PATCH put in `dispatch_message_id`, so the row keeps a
        // complete 4-field claim/recover correlation tuple across the whole intake.
        ...oneshotRecoveryTuple(event, submitted.id, submitted.spec?.endpoint),
        ...(submitted.spec?.model ? { model: submitted.spec.model } : {}),
        ...(submitted.spec?.backend ? { profile: `oneshot:${submitted.spec.backend}:${submitted.spec.effort || 'endpoint'}${submitted.spec.profile ? ':' + submitted.spec.profile : ''}` } : {}),
        ...(submitted.spec?.routing_sha256 ? { config_sha256: submitted.spec.routing_sha256 } : {}),
      },
    })
    if (!persisted) return failed('oneshot_admission_persist_failed')
  }
  if (deps.idempotency) await deps.idempotency.mark(args.idempotencyKey)
  return {
    action: 'sent',
    event_id: event.event_id,
    target,
    job_id: jobId,
    // The results consumer owns this dispatch from here: no A2A reply will ever come back, so the
    // reply handler must not register it as a pending job.
    delivery: 'oneshot-queue' as const,
    ...(run?.id != null ? { agent_run_id: run.id } : {}),
    message_id: submitted.id,
    ...(run?.id != null && deps.runs?.update ? { dispatch_admitted: true as const } : {}),
  }
}

async function resolveDispatchCwd(
  dispatch: TaskboardDispatch,
  opts: {
    cwd?: string
    taskboardUrl?: string
    resolveRepo?: boolean
    repoResolver?: TaskboardProjectRepoResolver
    httpDeadlineMs?: () => Promise<number>
    /**
     * A configured review pool peer was selected (G2-2 step 1). The job pins the full commit SHA
     * and the reply tuple binds it, so the launch-only exact checkout below does not apply.
     */
    poolReviewPeer?: boolean
  },
): Promise<{ ok: true; cwd?: string; launchWorktree?: string } | { ok: false; error: string; detail?: unknown }> {
  const resolver = opts.repoResolver ?? resolveTaskboardProjectRepo
  const eventType = dispatch.event.event_type
  const launchDelivery = deliveryUsesLaunchBroker(normalizeDispatchDelivery(process.env.TASKBOARD_DISPATCH_DELIVERY))
    && (eventType !== TASK_REVIEW_REQUESTED_EVENT_TYPE || envBool(process.env.TASKBOARD_DISPATCH_LAUNCH_REVIEW_REQUESTS, false))
  if (eventType === TASK_REVIEW_REQUESTED_EVENT_TYPE && reviewCommitBinding(dispatch.event).kind === 'commit' && !opts.poolReviewPeer) {
    if (!launchDelivery) return { ok: false, error: 'review_exact_checkout_requires_launch' }
    if (!envBool(process.env.TASKBOARD_DISPATCH_LAUNCH_WORKTREE, true)) return { ok: false, error: 'review_exact_checkout_requires_worktree' }
    const binding = reviewDispatchBinding(dispatch.event)
    if (!binding?.commitSha) return { ok: false, error: 'review_checkout_target_invalid' }
    let repository = binding.repoOwner && binding.repoName ? { repoOwner: binding.repoOwner, repoName: binding.repoName } : null
    if (!repository) {
      // Commit-only claims have no repository coordinates. Use authorized project metadata,
      // never task-payload URLs or the unchecked default cwd.
      const resolved = await resolver({ projectId: dispatch.event.scope.project_id,
        taskboardUrl: opts.taskboardUrl, allowRemoteGit: true })
      if (!resolved.ok) return { ok: false, error: resolved.error, detail: resolved.detail }
      if (resolved.project_id !== dispatch.event.scope.project_id) return { ok: false, error: 'review_repository_scope_mismatch' }
      repository = reviewRepositoryFromWorktree(resolved.launch_worktree)
      if (!repository) return { ok: false, error: 'review_repository_unavailable' }
    }
    // The deadline is signed live policy, read for this lookup; it has no fallback value.
    if (!opts.httpDeadlineMs) return { ok: false, error: 'review_http_deadline_unconfigured' }
    let deadlineMs: number
    try { deadlineMs = await opts.httpDeadlineMs() } catch { return { ok: false, error: 'review_http_deadline_unavailable' } }
    const checkout = await resolveReviewCheckout({ ...repository,
      ...(binding.prNumber != null ? { prNumber: binding.prNumber } : {}), commitSha: binding.commitSha }, { deadlineMs })
    return checkout.ok ? { ok: true, launchWorktree: checkout.worktree } : checkout
  }
  const resolveRepo = opts.resolveRepo ?? taskboardRepoResolutionEnabled()
  if (!resolveRepo) {
    const cwd = opts.cwd?.trim()
    return cwd ? { ok: true, cwd } : { ok: false, error: 'taskboard_dispatch_cwd_required' }
  }
  const resolved = await resolver({
    projectId: dispatch.event.scope.project_id,
    task: dispatch.task,
    taskboardUrl: opts.taskboardUrl,
    allowRemoteGit: launchDelivery,
  })
  if (!resolved.ok) return { ok: false, error: resolved.error, detail: resolved.detail }
  if (!resolved.cwd && !resolved.launch_worktree) return { ok: false, error: 'repo_resolution_failed', detail: 'resolved_repo_missing_cwd_and_launch_worktree' }
  return {
    ok: true,
    ...(resolved.cwd ? { cwd: resolved.cwd } : {}),
    ...(resolved.launch_worktree ? { launchWorktree: resolved.launch_worktree } : {}),
  }
}

export class A2ACodexJobSender implements CodexJobSender {
  constructor(
    private channel: A2AChannel,
    private opts: {
      requirePresence?: boolean
      /** The review pool sender (G2-2 step 1): a commit-bound review goes direct when its SHA is pinned. */
      poolReviewPeer?: boolean
      delivery?: DispatchDelivery
      replyTo?: string
      launchBrokerAgentId?: string
      launchTimeoutMs?: number
      launchPollMs?: number
      redis?: BlobRedis
    } = {},
  ) {}

  async send(targetAgentId: string, job: CodexJobRequest): Promise<CodexJobSendResult> {
    if (job.task_context?.event_type === TASK_REVIEW_REQUESTED_EVENT_TYPE
      && !stringValue(job.task_context.review_commit_sha) && job.task_context.review_commitless !== true) {
      return { ok: false, error: 'review_commit_unbound' }
    }
    if (job.task_context?.event_type === TASK_REVIEW_REQUESTED_EVENT_TYPE
      && stringValue(job.task_context.review_commit_sha) && !this.shouldLaunch(job)) {
      if (!this.opts.poolReviewPeer) return { ok: false, error: 'review_exact_checkout_requires_launch' }
      if (!pinnedReviewCommit(stringValue(job.task_context.review_commit_sha))) return { ok: false, error: 'review_commit_sha_not_pinned' }
    }
    if (this.shouldLaunch(job)) {
      // Check the launch contract before storing a large input. The launch request
      // is built again below because the contract can change during preflight.
      try { buildTaskboardLaunchRequest(job, { replyTo: this.opts.replyTo ?? DEFAULT_DISPATCHER_REPLY_TO }) }
      catch { return { ok: false, error: 'launch_request_invalid' } }
      // A launched worker has a new cwd_ref. Size against its maximum legal width
      // before asking the broker to provision it.
      const candidate = { ...job, cwd_ref: 'x'.repeat(96) }
      delete candidate.cwd
      delete candidate.launch_worktree
      const prepared = await this.prepareInput(candidate)
      if (!prepared.ok) return prepared
      const forwarded = { ...job, input: prepared.job.input }
      if (prepared.job.input_ref) {
        forwarded.input_preview = true
        forwarded.input_ref = prepared.job.input_ref
      }
      try { return await this.launchThenSend(targetAgentId, forwarded, prepared.blob) }
      catch { return { ok: false, error: 'launch_preflight_failed' } }
      finally { await discardUnsentInput(prepared.blob) }
    }
    return this.sendDirect(targetAgentId, job)
  }

  private async prepareInput(job: CodexJobRequest): Promise<PreparedDispatchInput> {
    const cap = this.channel.getMaxSendBytes?.() ?? Number(process.env.A2A_MAX_SEND_BYTES ?? 8192)
    const wrap = (text: string, extra?: Record<string, unknown>) => ({
      ...job,
      input: [{ type: 'text' as const, text }],
      ...(extra ?? {}),
    })
    const prompt = job.input[0]?.text ?? ''
    // The complete JSON body is the exact value checked by A2AChannel.
    if (Buffer.byteLength(JSON.stringify(job), 'utf8') <= cap) return { ok: true, job }
    if (job.input_ref) return { ok: false, error: 'input_claimcheck_ref_too_large' }
    if (job.input.length !== 1 || job.input[0]?.type !== 'text') {
      return { ok: false, error: 'input_claimcheck_unsupported_input' }
    }
    try {
      const redis = this.opts.redis ?? this.channel.getRedisClient()
      const built = await buildClaimCheckedInput(redis, prompt, cap, wrap)
      return {
        ok: true,
        job: built.body as CodexJobRequest,
        ...(built.ref ? { blob: { redis, ref: built.ref, state: 'owned' as const } } : {}),
      }
    } catch (error) {
      const message = error instanceof Error ? error.message : ''
      const reason = message.includes('exceeds max') ? 'input_claimcheck_too_large'
        : message.includes('ref-only') ? 'input_claimcheck_ref_too_large'
        : 'input_claimcheck_persist_failed'
      return { ok: false, error: reason }
    }
  }

  private shouldLaunch(job: CodexJobRequest): boolean {
    const delivery = normalizeDispatchDelivery(this.opts.delivery ?? process.env.TASKBOARD_DISPATCH_DELIVERY)
    if (!deliveryUsesLaunchBroker(delivery)) return false
    const eventType = typeof job.task_context?.event_type === 'string' ? job.task_context.event_type : ''
    if (eventType === TASK_REVIEW_REQUESTED_EVENT_TYPE) {
      return envBool(process.env.TASKBOARD_DISPATCH_LAUNCH_REVIEW_REQUESTS, false)
    }
    return true
  }

  private async sendDirect(targetAgentId: string, job: CodexJobRequest, requireExplicitCapacity = false, ownedBlob?: DispatchInputBlob): Promise<CodexJobSendResult> {
    let blob = ownedBlob
    try {
      if (!job.cwd?.trim() && !isValidCwdRef(job.cwd_ref)) {
        return { ok: false, error: 'taskboard_dispatch_cwd_required' }
      }
      const outboundJob: CodexJobRequest = { ...job }
      if (requireExplicitCapacity || (this.opts.requirePresence ?? envBool(process.env.TASKBOARD_DISPATCH_REQUIRE_TARGET_PRESENCE, DEFAULT_REQUIRE_TARGET_PRESENCE))) {
        const presence = await this.targetPresent(targetAgentId, job)
        if (!presence.ok) return presence
        if (!presence.cwdRef) {
          return { ok: false, error: `target_selector_unavailable:${targetAgentId}` }
        }
        if (outboundJob.cwd_ref && outboundJob.cwd_ref !== presence.cwdRef) {
          return { ok: false, error: `target_selector_conflict:${targetAgentId}` }
        }
        outboundJob.cwd_ref = presence.cwdRef
        delete outboundJob.cwd
      }
      const prepared = await this.prepareInput(outboundJob)
      if (!prepared.ok) return prepared
      blob = ownedBlob ?? prepared.blob
      let res: ReturnType<typeof unwrapToolResult>
      const body = JSON.stringify(prepared.job)
      // Only this worker-job publication can make the input reference reachable.
      retainInput(blob)
      try {
        res = unwrapToolResult(await this.channel.callTool('a2a_send', {
          to: targetAgentId,
          type: 'request',
          thread: job.thread_key,
          body,
        }))
      } catch {
        return { ok: false, error: 'endpoint_transport_drop' }
      }
      if (definitelyUnsent(res) && blob) blob.state = 'owned'
      return res?.ok ? { ok: true, id: res.id, target_agent_id: targetAgentId, reply_binding: 'direct' } : { ok: false, error: res?.error ?? 'send_failed' }
    } finally { await discardUnsentInput(blob) }
  }

  private async launchThenSend(targetAgentId: string, job: CodexJobRequest, blob?: DispatchInputBlob): Promise<CodexJobSendResult> {
    const brokerAgentId = launchBrokerAgentId(this.opts.launchBrokerAgentId, targetAgentId)
    if (this.opts.requirePresence ?? envBool(process.env.TASKBOARD_DISPATCH_REQUIRE_TARGET_PRESENCE, DEFAULT_REQUIRE_TARGET_PRESENCE)) {
      const presence = await this.targetPresent(brokerAgentId, undefined, false)
      if (!presence.ok) return presence
    }

    const launch = buildTaskboardLaunchRequest(job, {
      replyTo: this.opts.replyTo ?? DEFAULT_DISPATCHER_REPLY_TO,
    })
    let launchSent: Record<string, any> | null
    try {
      launchSent = unwrapToolJson(await this.channel.callTool('a2a_send', {
        to: brokerAgentId,
        type: 'request',
        thread: job.thread_key,
        body: JSON.stringify(launch),
      }))
    } catch {
      return { ok: false, error: 'endpoint_transport_drop' }
    }
    if (!launchSent?.ok || typeof launchSent.id !== 'string') {
      return { ok: false, error: launchSent?.error ?? 'launch_send_failed' }
    }

    let launchResult: { ok: true; body: Record<string, unknown> } | { ok: false; error: string }
    try { launchResult = await this.waitForLaunchResult(launchSent.id, launch.job_id, brokerAgentId) }
    catch {
      return { ok: false, error: 'launch_result_wait_failed', launch_message_id: launchSent.id, launch_job_id: launch.job_id }
    }
    if (!launchResult.ok) {
      return { ok: false, error: launchResult.error, launch_message_id: launchSent.id, launch_job_id: launch.job_id }
    }

    const workerAgentId = stringValue(launchResult.body.agent_id)
    if (!workerAgentId || !TOKEN_RE.test(workerAgentId)) {
      return { ok: false, error: 'launch_result_missing_agent_id', launch_message_id: launchSent.id, launch_job_id: launch.job_id }
    }
    const workerCwd = validateLaunchResultCwd(launchResult.body.cwd, launchResult.body.worktree_path)
    if (!workerCwd.ok) {
      return { ok: false, error: workerCwd.error, launch_message_id: launchSent.id, launch_job_id: launch.job_id }
    }
    const workerCwdRef = launchResult.body.cwd_ref
    if (!isValidCwdRef(workerCwdRef)) {
      return { ok: false, error: 'launch_result_invalid_cwd_ref', launch_message_id: launchSent.id, launch_job_id: launch.job_id }
    }
    const workerJob = { ...job, cwd_ref: workerCwdRef }
    delete workerJob.cwd
    delete workerJob.launch_worktree
    // The dispatcher sends the job to the launched worker itself, so the reply binds to this
    // transport id (sendDirect sets reply_binding 'direct'); review #831 G2-1 / SA-10.
    const jobSent = await this.sendDirect(workerAgentId, workerJob, true, blob)
    return jobSent.ok
      ? { ...jobSent, target_agent_id: workerAgentId, launch_message_id: launchSent.id, launch_job_id: launch.job_id }
      : { ...jobSent, launch_message_id: launchSent.id, launch_job_id: launch.job_id }
  }

  private async waitForLaunchResult(corr: string, launchJobId: string, brokerAgentId: string): Promise<{ ok: true; body: Record<string, unknown> } | { ok: false; error: string }> {
    const wait = unwrapToolJson(await this.channel.callTool('a2a-inbox-messages', {
      action: 'wait',
      type: 'reply',
      from: brokerAgentId,
      corr,
      schema: LAUNCH_RESULT_SCHEMA,
      job_id: launchJobId,
      timeout_ms: this.opts.launchTimeoutMs ?? envInt(process.env.TASKBOARD_DISPATCH_LAUNCH_TIMEOUT_MS, 300_000),
      poll_ms: this.opts.launchPollMs ?? envInt(process.env.TASKBOARD_DISPATCH_LAUNCH_POLL_MS, 500),
      limit: 10,
    }))
    if (!wait?.ok) return { ok: false, error: wait?.error ?? 'launch_result_wait_failed' }
    if (wait.timed_out) return { ok: false, error: 'launch_result_timeout' }
    const messages = Array.isArray(wait.messages) ? wait.messages : []
    if (messages.length === 0) return { ok: false, error: 'bad_launch_result' }
    const bodies: Record<string, unknown>[] = []
    for (const msg of messages) {
      if (typeof msg?.id === 'string') {
        await this.channel.callTool('a2a-inbox-messages', { action: 'ack', id: msg.id }).catch(() => {})
      }
      if (msg?.from !== brokerAgentId) return { ok: false, error: 'unexpected_launch_result_sender' }
      const bodyText = typeof msg?.body === 'string' ? msg.body : ''
      let body: Record<string, unknown> | null = null
      try {
        const parsed = JSON.parse(bodyText)
        if (parsed && typeof parsed === 'object' && !Array.isArray(parsed)) body = parsed as Record<string, unknown>
      } catch {}
      if (!body || body.schema !== LAUNCH_RESULT_SCHEMA || body.job_id !== launchJobId) {
        return { ok: false, error: 'bad_launch_result' }
      }
      if (body.status === 'launched' && body.parent_agent_id !== brokerAgentId) {
        return { ok: false, error: 'unexpected_launch_result_parent' }
      }
      bodies.push(body)
    }
    const fingerprints = new Set(bodies.map((body) => JSON.stringify([
      body.status,
      body.job_id,
      body.agent_id,
      body.parent_agent_id,
      body.cwd,
      body.worktree_path,
      body.cwd_ref,
      body.error,
    ])))
    if (fingerprints.size !== 1) return { ok: false, error: 'conflicting_launch_results' }
    const body = bodies[0]!
    if (body.status !== 'launched') return {
      ok: false,
      error: stringValue(body.error) ?? 'launch_failed',
    }
    return { ok: true, body }
  }

  private async targetPresent(targetAgentId: string, job?: CodexJobRequest, requireJobCapacity = true): Promise<{ ok: true; cwdRef?: string } | { ok: false; error: string }> {
    try {
      const res = unwrapToolResult(await this.channel.callTool('a2a_peer_capabilities', { agent_id: targetAgentId }))
      if (!res?.ok) return { ok: false, error: `target_not_present:${targetAgentId}` }
      if (requireJobCapacity && res.can_accept_jobs !== true) {
        const admission = res.execution_policy?.admission
        const lifecycleReason = typeof res.lifecycle?.reason === 'string' && /^[a-z-]{1,64}$/.test(res.lifecycle.reason)
          ? res.lifecycle.reason
          : 'lifecycle-unavailable'
        const reason = admission?.ready === true
          ? lifecycleReason
          : typeof admission?.reason === 'string' && /^[a-z-]{1,64}$/.test(admission.reason)
            ? admission.reason
            : 'unavailable'
        const source = typeof admission?.cwd_source === 'string' && /^[a-z-]{1,64}$/.test(admission.cwd_source)
          ? admission.cwd_source
          : 'none'
        return { ok: false, error: `target_not_ready:${targetAgentId}:${reason}:${source}` }
      }
      const admission = res.execution_policy?.admission
      const cwdRef = isValidCwdRef(admission?.cwd_ref) && admission?.default_state === 'one' && admission?.ready === true
        ? admission.cwd_ref
        : undefined
      if (requireJobCapacity && !cwdRef) return { ok: false, error: `target_selector_unavailable:${targetAgentId}` }
      const reviewRole = canonicalReviewRole(stringValue(job?.task_context?.review_role_key))
      if (!reviewRole) return { ok: true, ...(cwdRef ? { cwdRef } : {}) }
      const detail = unwrapToolJson(await this.channel.callTool('a2a_peer_detail', { agent_ids: [targetAgentId] }))
      const peer = Array.isArray(detail?.peers)
        ? detail.peers.find((candidate: any) => candidate?.id === targetAgentId)
        : null
      const profile = peer?.profile
      const revision = stringValue(profile?.revision)
      if (
        !peer || profile?.role !== reviewRole || profile?.profile_id !== reviewRole ||
        profile?.source !== `roles/${reviewRole}` || !revision || !/^[a-f0-9]{8,64}$/.test(revision) ||
        !Number.isInteger(profile?.soul_bytes) || profile.soul_bytes <= 0
      ) {
        return { ok: false, error: `reviewer_profile_mismatch:${reviewRole}` }
      }
      return { ok: true, ...(cwdRef ? { cwdRef } : {}) }
    } catch (e) {
      return { ok: false, error: `target_presence_check_failed:${sanitizeUpstreamError(errorMessage(e), 128)}` }
    }
  }
}

function envBool(value: string | undefined, fallback: boolean): boolean {
  if (value == null || value.trim() === '') return fallback
  const normalized = value.trim().toLowerCase()
  if (['1', 'true', 'yes', 'on'].includes(normalized)) return true
  if (['0', 'false', 'no', 'off'].includes(normalized)) return false
  return fallback
}

function envInt(value: string | undefined, fallback: number): number {
  const n = Number(value)
  return Number.isInteger(n) && n > 0 ? n : fallback
}

/** Schedule release polling within the runtime's signed 32-bit timer range. */
export function startReleaseSweep(opts: {
  env: Record<string, string | undefined>
  sweep: () => Promise<unknown>
  onError: () => void
  schedule?: (callback: () => void, delay: number) => ReturnType<typeof setInterval>
}): ReturnType<typeof setInterval> {
  const configured = envInt(opts.env.TASKBOARD_DISPATCH_RELEASE_SWEEP_MS, 60_000)
  // Oversized timers become near-immediate timers in the runtime. Use the default instead.
  const delay = configured <= 2_147_483_647 ? configured : 60_000
  const timer = (opts.schedule ?? setInterval)(() => { void opts.sweep().catch(opts.onError) }, delay)
  timer.unref?.()
  return timer
}

function envList(value: string | undefined): string[] {
  if (!value) return []
  return value.split(/[,\s]+/).map((s) => s.trim()).filter(Boolean)
}

/**
 * Delivery mode for a task moved to In Progress.
 *
 * `launch` and `direct` stay exactly as they were so an operator can roll back with one env
 * change. `oneshot-queue` replaces ONLY the In-Progress build dispatch: the ticket is
 * pushed onto the fleet one-shot queue instead of being brokered into a long-lived Codex peer.
 * Review requests keep the launch-broker path under `oneshot-queue`, because the queue builds
 * code; it does not review it.
 */
export type DispatchDelivery = 'direct' | 'launch' | 'oneshot-queue'

function normalizeDispatchDelivery(value: unknown): DispatchDelivery {
  if (value === 'launch') return 'launch'
  if (value === 'oneshot-queue') return 'oneshot-queue'
  return 'direct'
}

/** True when dispatch may ask for a remote (launcher-cloned) worktree instead of a local cwd. */
function deliveryUsesLaunchBroker(delivery: DispatchDelivery): boolean {
  return delivery === 'launch' || delivery === 'oneshot-queue'
}

/**
 * Resolve the Redis that carries the `oneshot:intake` / `oneshot:results` streams.
 *
 * There is deliberately NO fallback to the dispatcher's A2A bus `REDIS_URL`. The compose default
 * for that variable is `redis://redis:6379` — the container-local Redis, which the fleet queue
 * never reads. Falling back to it produced the worst possible failure shape: the dispatcher pushed
 * its intake into a private stream, every ticket LOOKED dispatched, presence stayed green, and no
 * build ever ran. The queue Redis is therefore an explicit deployment decision, and the mode
 * refuses to start without it.
 *
 * @param env Environment snapshot (injectable for tests).
 * @returns The pinned URL, or `oneshot_queue_redis_url_required` when unset/blank.
 */
export function resolveOneshotRedisUrl(
  env: Record<string, string | undefined> = process.env,
): { ok: true; url: string } | { ok: false; error: 'oneshot_queue_redis_url_required' } {
  const url = (env.TASKBOARD_DISPATCH_ONESHOT_REDIS_URL ?? '').trim()
  if (!url) return { ok: false, error: 'oneshot_queue_redis_url_required' }
  return { ok: true, url }
}

/** Which of the two queue connections a factory call builds. */
export type OneshotRedisRole = 'intake' | 'results'

/** Builds one Redis connection. Injectable so the connection split is testable without a server. */
export type OneshotRedisClientFactory = (url: string, role: OneshotRedisRole) => { send(cmd: string, args: string[]): Promise<any> }

/**
 * Resilient-client options per role. The results connection blocks in XREADGROUP BLOCK,
 * and a liveness PING queued behind that block would read as a dead socket, so it runs without the probe.
 */
export function oneshotRedisClientOptions(role: OneshotRedisRole): { label: string; probe: boolean } {
  return { label: `taskboard-oneshot-${role}`, probe: role !== 'results' }
}

const bunRedisClientFactory: OneshotRedisClientFactory = (url, role) => createResilientRedis(url, oneshotRedisClientOptions(role))

function asOneshotRedis(client: { send(cmd: string, args: string[]): Promise<any> }): OneshotRedis {
  return { send: (cmd, args) => client.send(cmd, args as string[]) }
}

/**
 * Build the two Redis connections the queue mode runs on.
 *
 * The results consumer issues `XREADGROUP … BLOCK <ms>`. Sharing one connection with the intake
 * `XADD` put a blocking read on the same socket as every dispatch write, so a dispatch could sit
 * behind the consumer's block window. Two clients keep the dispatch path off the blocking read's
 * critical path: `intake` also serves the await watchdog (both of which are non-blocking), while
 * `results` is the blocking consumer's own connection.
 *
 * @param url The pinned queue Redis URL.
 * @param factory Connection factory; defaults to a resilient Redis client per role.
 * @returns Two DISTINCT clients — asserting they are not the same object is the point.
 */
export function createOneshotRedisClients(
  url: string,
  factory: OneshotRedisClientFactory = bunRedisClientFactory,
): { intake: OneshotRedis; results: OneshotRedis } {
  return { intake: asOneshotRedis(factory(url, 'intake')), results: asOneshotRedis(factory(url, 'results')) }
}

function launchBrokerAgentId(configured: string | undefined, fallback: string): string {
  const fromOpts = configured?.trim()
  if (fromOpts && TOKEN_RE.test(fromOpts)) return fromOpts
  const fromEnv = process.env.TASKBOARD_DISPATCH_LAUNCH_BROKER_AGENT_ID?.trim()
  if (fromEnv && TOKEN_RE.test(fromEnv)) return fromEnv
  return fallback
}

function validateLaunchResultCwd(
  cwdValue: unknown,
  worktreeValue: unknown,
): { ok: true; cwd: string } | { ok: false; error: 'launch_result_missing_cwd' | 'launch_result_invalid_cwd' } {
  const provided = [cwdValue, worktreeValue].filter((value) => value !== undefined && value !== null)
  if (provided.length === 0) return { ok: false, error: 'launch_result_missing_cwd' }

  const validated: string[] = []
  for (const value of provided) {
    if (typeof value !== 'string' || value.length === 0 || value !== value.trim()) {
      return { ok: false, error: 'launch_result_invalid_cwd' }
    }
    if (Buffer.byteLength(value, 'utf8') > LAUNCH_RESULT_CWD_MAX_BYTES || /[\x00-\x1f\x7f]/.test(value)) {
      return { ok: false, error: 'launch_result_invalid_cwd' }
    }
    if (!path.posix.isAbsolute(value) || value.includes('\\') || value.split('/').includes('..')) {
      return { ok: false, error: 'launch_result_invalid_cwd' }
    }
    const normalized = path.posix.normalize(value)
    if (normalized !== value) return { ok: false, error: 'launch_result_invalid_cwd' }
    validated.push(value)
  }

  if (new Set(validated).size !== 1) return { ok: false, error: 'launch_result_invalid_cwd' }
  return { ok: true, cwd: validated[0]! }
}

export function buildTaskboardLaunchRequest(
  job: CodexJobRequest,
  opts: { replyTo?: string } = {},
): TaskboardLaunchRequest {
  const managedIssue = managedTaskboardWorkerContractIssue(process.env)
  if (managedIssue) throw new Error(`managed_worker_contract_violation:${managedIssue}`)
  const worktree = launchWorktreeSpec(job)
  const profile = launchProfileForJob(job)
  const reviewCommit = stringValue(job.task_context?.review_commit_sha)
  if (profile.review && reviewCommit && (!/^(?:[a-f0-9]{40}|[a-f0-9]{64})$/.test(reviewCommit)
    || !worktree?.endsWith(`@${reviewCommit}`))) throw Error('review_launch_checkout_invalid')
  const allowWrite = deploymentContractRequired(process.env)
    ? true
    : envBool(process.env.TASKBOARD_DISPATCH_LAUNCH_ALLOW_WRITE, worktree != null)
  const roleScopes = envList(process.env.TASKBOARD_DISPATCH_LAUNCH_ROLE_SCOPES)
  // The taskboard dispatcher keeps qwen EXPLICITLY: the model is named by this
  // dispatcher-scoped env and forwarded as policy.model, so the launcher routes it locally by
  // exact match. Reviews use only their configured reviewer model and never the build default.
  const model = profile.review ? job.model?.trim() : process.env.TASKBOARD_DISPATCH_MODEL?.trim()
  const policy = {
    allow_write: allowWrite,
    sandbox: 'danger-full-access',
    ...(model ? { model } : {}),
    ...(envInt(process.env.TASKBOARD_DISPATCH_LAUNCH_TURN_TIMEOUT_MS, 0) > 0
      ? { turn_timeout_ms: envInt(process.env.TASKBOARD_DISPATCH_LAUNCH_TURN_TIMEOUT_MS, 300_000) }
      : {}),
    ...(roleScopes.length ? { role_scopes: roleScopes } : {}),
  }
  return {
    schema: LAUNCH_REQUEST_SCHEMA,
    job_id: `launch-${safeId(job.job_id)}`,
    label: taskboardLaunchLabel(job),
    mode: process.env.TASKBOARD_DISPATCH_LAUNCH_MODE ?? 'shim',
    role: profile.role,
    profile_id: profile.profileId,
    soul_ref: profile.soulRef,
    profile_required: profile.required,
    cleanup_policy: process.env.TASKBOARD_DISPATCH_LAUNCH_CLEANUP_POLICY ?? 'remove-after-job',
    ...(opts.replyTo ? { reply_to: opts.replyTo } : {}),
    ...(worktree ? { worktree } : {}),
    policy,
  }
}

/**
 * Select the launch persona for one job.
 *
 * A review job uses its canonical reviewer role, profile and soul, and it requires a commit or
 * an explicit commitless binding. Any other job uses the configured developer launch settings.
 *
 * @param job The job to launch.
 * @returns The role, profile id, soul reference, profile requirement and review flag.
 * @throws Error `reviewer_launch_profile_invalid` or `review_launch_commit_unbound` for a review
 *   job without a matching reviewer profile or commit binding.
 */
export function launchProfileForJob(job: CodexJobRequest): { role: string; profileId: string; soulRef: string; required: boolean; review: boolean } {
  const context = job.task_context
  if (context?.event_type === TASK_REVIEW_REQUESTED_EVENT_TYPE) {
    const role = canonicalReviewRole(stringValue(context.review_role_key))
    if (!role || context.reviewer_profile_required !== true || context.reviewer_profile_role !== role || context.reviewer_profile_id !== role) {
      throw Error('reviewer_launch_profile_invalid')
    }
    if (!stringValue(context.review_commit_sha) && context.review_commitless !== true) throw Error('review_launch_commit_unbound')
    return { role, profileId: role, soulRef: `roles/${role}`, required: true, review: true }
  }
  const role = process.env.TASKBOARD_DISPATCH_LAUNCH_ROLE ?? 'developer'
  return { role, profileId: process.env.TASKBOARD_DISPATCH_LAUNCH_PROFILE_ID ?? role,
    soulRef: process.env.TASKBOARD_DISPATCH_LAUNCH_SOUL_REF ?? 'roles/developer',
    required: envBool(process.env.TASKBOARD_DISPATCH_LAUNCH_PROFILE_REQUIRED, false), review: false }
}

function launchWorktreeSpec(job: CodexJobRequest): string | null {
  if (!envBool(process.env.TASKBOARD_DISPATCH_LAUNCH_WORKTREE, true)) return null
  const explicit = job.launch_worktree?.trim()
  if (explicit) return explicit
  const cwd = job.cwd?.trim()
  if (!cwd) return null
  const baseRef = process.env.TASKBOARD_DISPATCH_LAUNCH_BASE_REF?.trim() || 'origin/main'
  return `${cwd}@${baseRef}`
}

function taskboardLaunchLabel(job: CodexJobRequest): string {
  const taskId = job.task_id != null ? `task-${job.task_id}` : job.job_id
  return safeId(`${process.env.TASKBOARD_DISPATCH_LAUNCH_LABEL_PREFIX ?? 'taskboard'}-${taskId}`).slice(0, 96)
}

function uniqueStrings(values: string[]): string[] {
  const out: string[] = []
  const seen = new Set<string>()
  for (const value of values) {
    if (!seen.has(value)) {
      seen.add(value)
      out.push(value)
    }
  }
  return out
}

export class TaskboardHttpRunStore implements TaskboardRunStore {
  private baseUrl: string
  private claimantId: string
  private claimLeaseSeconds: number
  private commentIdempotencyRequired = false
  private minimumLeaseWindowMs: number
  /** Hard deadline for every taskboard HTTP request, in ms. */
  private timeoutMs: number
  /** Fencing credentials per run id. Every mutation of a claimed run must carry them.
   * They are process-local on purpose: the credential is never persisted on the shared
   * bus, so a process that restarts holds no copy of it and must recover the fence through
   * `claim/recover` -- which rotates it and leaves any other still-alive writer stale. */
  private claimCredentials = new Map<number, AgentRunClaimCredentials>()
  constructor(
    baseUrl: string,
    private token?: string | null,
    private reviewTokens: Record<string, string | undefined> = reviewTokensFromEnv(),
    private v2Token: string = taskboardV2TokenFromEnv(process.env, reviewTokens),
    claimantId?: string,
    timeoutMs?: number,
  ) {
    this.baseUrl = baseUrl.replace(/\/+$/, '')
    // A claimant id identifies this dispatcher *process*. It must be unique per process: two
    // processes sharing one id would each believe they own the other's lease.
    this.claimantId = claimantId?.trim()
      || `${process.env.A2A_AGENT_ID ?? 'taskboard-dispatcher'}:${crypto.randomUUID()}`
    this.claimLeaseSeconds = clampLeaseSeconds(
      envInt(process.env.TASKBOARD_DISPATCH_CLAIM_LEASE_SECONDS, AGENT_RUN_CLAIM_DEFAULT_LEASE_SECONDS),
    )
    this.minimumLeaseWindowMs = AGENT_RUN_CLAIM_MIN_LEASE_SECONDS * 1000
    this.timeoutMs = Math.max(
      1_000,
      timeoutMs ?? envInt(process.env.TASKBOARD_DISPATCH_HTTP_TIMEOUT_MS, TASKBOARD_HTTP_TIMEOUT_MS_DEFAULT),
    )
  }

  /**
   * Every taskboard fetch with a hard deadline.
   *
   * Unbounded, a single black-holed connection (accepted, then silent, no RST) freezes whatever
   * loop was awaiting it: the claim path would stop dispatching, and the one-shot results loop
   * would stop commenting for EVERY ticket, with its 30s sweep — the only retry a pending
   * comment gets short of a restart — never running again. A bounded fetch fails fast with a
   * timeout error and the caller's existing retry (claim redelivery, the PEL sweep) handles it
   * exactly as designed for a taskboard failure.
   */
  private fetchWithTimeout(url: string, init: RequestInit = {}): Promise<Response> {
    return fetch(url, { ...init, signal: AbortSignal.timeout(this.timeoutMs) })
  }

  /** Bound the credential map: a dispatcher runs for weeks and claims every fire. */
  private sweepExpiredClaimCredentials(nowMs = Date.now()): void {
    for (const [runId, credentials] of this.claimCredentials) {
      if (credentials.leaseExpiresAtMs <= nowMs) this.claimCredentials.delete(runId)
    }
  }

  /**
   * Atomically claim the canonical run for this event.
   *
   * Replaces the legacy list-then-create against `POST /api/agent-runs`, which this Taskboard
   * refuses outright: it raises 409 `agent_run_claim_required` for any create carrying a
   * `trigger_event_id` and a dispatcher `source_component`, so that path could never create a run.
   */
  async createOrReuse(event: TaskboardEventEnvelope, targetAgentId: string): Promise<AgentRunRecord | null> {
    this.sweepExpiredClaimCredentials()
    const taskId = event.scope.task_id
    if (taskId == null) return null
    // A review event MUST carry its immutable binding. Without it the server judges the event by
    // the task's fire_generation and settles a live review `obsolete`, so failing closed here (the
    // message naks and is redelivered) is strictly safer than claiming without it.
    const isReviewEvent = event.event_type === TASK_REVIEW_REQUESTED_EVENT_TYPE
    const reviewBinding = isReviewEvent ? reviewDispatchBinding(event) : null
    if (isReviewEvent && !reviewBinding) throw new Error('agent_run_claim_review_binding_unverified')
    const request = buildAgentRunClaimRequest({
      taskId,
      role: roleForTask(event),
      sourceComponent: TASKBOARD_SOURCE_COMPONENT,
      targetAgentId,
      fireGeneration: event.idempotency.fire_generation,
      triggerEventId: event.event_id,
      claimantId: this.claimantId,
      leaseSeconds: this.claimLeaseSeconds,
      dispatchJobId: jobIdForEvent(event),
      dispatchThreadKey: threadKeyForEvent(event),
      reviewBinding,
    })
    const res = await this.fetchWithTimeout(`${this.baseUrl}/api/agent-runs/claim`, {
      method: 'POST',
      headers: this.headers(),
      body: JSON.stringify(request),
    })
    if (!res.ok) throw new Error(`agent_run_claim_failed:${res.status}`)
    const parsed = parseAgentRunClaimResponse(await res.json().catch(() => null), {
      claimantId: this.claimantId,
      minimumLeaseWindowMs: this.minimumLeaseWindowMs,
    })
    if (parsed.outcome === 'dispatch') {
      this.claimCredentials.set(parsed.runId, parsed.credentials)
      return {
        ...parsed.run,
        id: parsed.runId,
        dispatch_claim_allowed: true,
        dispatch_claim_disposition: parsed.disposition,
      }
    }
    return {
      ...parsed.run,
      id: parsed.runId,
      dispatch_claim_allowed: false,
      dispatch_claim_disposition: parsed.disposition,
      dispatch_claim_retryable: parsed.retryable,
      ...(parsed.settlementAuthority ? { dispatch_claim_settlement_authority: parsed.settlementAuthority } : {}),
    }
  }

  /**
   * Mutate a run, always fenced (#11240 / F2 + F4).
   *
   * Two server rules make this more than a PATCH. Once a claim sets a fence,
   * `_validate_agent_run_claim_credentials` rejects an unfenced mutation with 409
   * `stale_agent_run_claim`; and `update_agent_run` rejects ANY mutation of a non-terminal fenced
   * row whose lease has lapsed with 409 `agent_run_claim_expired`. The fence is never cleared on
   * the PATCH path, so a run that outlives its lease -- which is every real worker -- could
   * otherwise never be moved off `spawning`.
   *
   * So: never send an unfenced mutation. If credentials are missing or expired, recover ownership
   * first via `claim/recover`, which restores write authority for an admitted run without
   * authorizing a redispatch. If recovery is impossible, fail closed locally.
   */
  async update(runId: number, update: Record<string, unknown>): Promise<void> {
    const credentials = this.liveClaimCredentials(runId) ?? await this.recoverClaim(runId)
    if (!credentials) throw new Error('agent_run_update_unfenced_refused')
    const res = await this.patchRun(runId, update, credentials)
    if (res.ok) return
    // The lease can lapse between the check above and the write. Recover once and retry.
    if (res.status === 409 && await this.claimRejectedForFence(res)) {
      this.claimCredentials.delete(runId)
      const recovered = await this.recoverClaim(runId)
      if (!recovered) throw new Error('agent_run_update_claim_unrecoverable')
      const retry = await this.patchRun(runId, update, recovered)
      if (!retry.ok) throw new Error(`agent_run_update_failed:${retry.status}`)
      return
    }
    throw new Error(`agent_run_update_failed:${res.status}`)
  }

  private patchRun(runId: number, update: Record<string, unknown>, credentials: AgentRunClaimCredentials): Promise<Response> {
    return this.fetchWithTimeout(`${this.baseUrl}/api/agent-runs/${runId}`, {
      method: 'PATCH',
      headers: this.headers(),
      body: JSON.stringify({
        ...update,
        claim_token: credentials.token,
        claim_fencing_token: credentials.fencingToken,
      }),
    })
  }

  /** Credentials for this run that are still inside their lease. */
  private liveClaimCredentials(runId: number): AgentRunClaimCredentials | null {
    const credentials = this.claimCredentials.get(runId)
    if (!credentials) return null
    // Require the same usable window a fresh claim demands, so we do not start a write with a
    // lease that lapses mid-flight.
    if (credentials.leaseExpiresAtMs <= Date.now() + this.minimumLeaseWindowMs) {
      this.claimCredentials.delete(runId)
      return null
    }
    return credentials
  }

  /** Whether a 409 is a fencing rejection (as opposed to a lifecycle conflict). */
  private async claimRejectedForFence(res: Response): Promise<boolean> {
    const body = await res.clone().json().catch(() => null)
    const detail = exactString(objectRecord(body)?.detail)
    return detail === 'agent_run_claim_expired' || detail === 'stale_agent_run_claim'
  }

  /**
   * Re-acquire write ownership of an admitted run.
   *
   * `claim/recover` accepts only `spawning`/`running` rows and demands the exact durable
   * correlation tuple the admission PATCH already wrote, so the run itself is the proof of
   * ownership. It returns `dispatch_allowed:false` -- recovery never authorizes a second dispatch.
   */
  private async recoverClaim(runId: number): Promise<AgentRunClaimCredentials | null> {
    const run = await this.getRun(runId)
    if (!run) return null
    // An unfenced row needs no credentials; the server accepts a plain mutation. Synthesize
    // nothing -- report it so the caller fails closed rather than guessing.
    const correlation = {
      dispatch_job_id: exactString(run.dispatch_job_id),
      dispatch_thread_key: exactString(run.dispatch_thread_key),
      dispatch_message_id: exactString(run.dispatch_message_id),
      dispatched_agent_id: exactString(run.dispatched_agent_id),
    }
    if (Object.values(correlation).some((value) => value == null)) return null
    const res = await this.fetchWithTimeout(`${this.baseUrl}/api/agent-runs/${runId}/claim/recover`, {
      method: 'POST',
      headers: this.headers(),
      body: JSON.stringify({
        contract_version: AGENT_RUN_CLAIM_CONTRACT_VERSION,
        claimant_id: this.claimantId,
        lease_seconds: this.claimLeaseSeconds,
        ...correlation,
      }),
    })
    if (!res.ok) {
      if (res.status === 404) return null
      if (res.status === 409) {
        const detail = exactString(objectRecord(await res.json().catch(() => null))?.detail)
        if (detail && ['agent_run_claim_not_recoverable','agent_run_claim_recovery_correlation_incomplete','agent_run_claim_recovery_correlation_mismatch','agent_run_claim_recovery_refused'].includes(detail)) return null
      }
      throw new Error(`agent_run_recovery_read_failed:${res.status}`)
    }
    const parsed = parseAgentRunClaimRecoveryResponse(await res.json().catch(() => null), {
      claimantId: this.claimantId,
      minimumLeaseWindowMs: this.minimumLeaseWindowMs,
    })
    this.claimCredentials.set(parsed.runId, parsed.credentials)
    return parsed.credentials
  }

  private async getRun(runId: number): Promise<Record<string, unknown> | null> {
    const res = await this.fetchWithTimeout(`${this.baseUrl}/api/agent-runs/${runId}`, { headers: this.headers(false) })
    if (res.status === 404) return null
    if (!res.ok) throw new Error(`agent_run_read_failed:${res.status}`)
    const run = objectRecord(await res.json().catch(() => null))
    if (!run || Number(run.id) !== runId || typeof run.status !== 'string') throw new Error('agent_run_read_invalid_response')
    return run
  }

  async findByJob(jobId: string): Promise<AgentRunRecord | null> {
    return this.findActiveRun((run) => run.dispatch_job_id === jobId)
  }

  async findBySession(sessionId: string): Promise<AgentRunRecord | null> {
    return this.findActiveRun((run) => run.session_id === sessionId)
  }

  async findByTask(taskId: number): Promise<AgentRunRecord | null> {
    return this.findActiveRun((run) => Number(run.task_id) === taskId)
  }

  async findPendingWritebacks(): Promise<AgentRunRecord[]> {
    const res = await this.fetchWithTimeout(`${this.baseUrl}/api/agent-runs?status=running&limit=200`, { headers: this.headers(false) })
    if (!res.ok) return []
    const body = await res.json().catch(() => null)
    const rows: AgentRunRecord[] = Array.isArray(body) ? body : Array.isArray(body?.items) ? body.items : []
    return rows.filter((run) => run.failure_class === 'review_writeback_pending')
  }

  private async findActiveRun(matches: (run: AgentRunRecord) => boolean): Promise<AgentRunRecord | null> {
    // `dispatching` is LAST: it is the pre-`spawning` crash shape (a dispatcher that died between
    // the intake XADD and the `spawning` PATCH), and when a ticket has both a `spawning`/`running`
    // row and a `dispatching` row the former is the live build, so the crash shape must never be
    // consulted first (#12024 r13 CR finding 4 pins this list and this order). Reaching it is what
    // lets the settle name the row it is acting on: when the row is fenceable the settle walks it
    // to the terminal, and when it is not — the crash itself, where the claim/recover tuple
    // went out on the `dispatching` PATCH as a placeholder (`oneshot:pending:<job id>` /
    // `oneshot-queue:pending`) that only the never-sent `spawning` PATCH would complete — the
    // client's field check passes and `recoverClaim` sends the request, but the server refuses
    // the `dispatching` row on status grounds, so the caller takes the non-retryable path and
    // still leaves exactly one comment, one ACK and a log line naming the run id.
    for (const status of ['spawning', 'running', 'dispatching']) {
      const res = await this.fetchWithTimeout(`${this.baseUrl}/api/agent-runs?status=${encodeURIComponent(status)}&limit=200`, { headers: this.headers(false) })
      if (!res.ok) throw new Error(`agent_run_list_read_failed:${res.status}`)
      const body = await res.json()
      if (!Array.isArray(body) && !Array.isArray(body?.items)) throw new Error('agent_run_list_invalid_response')
      const rows: AgentRunRecord[] = Array.isArray(body) ? body : Array.isArray(body?.items) ? body.items : []
      const match = rows.find(matches)
      if (match) return match
    }
    return null
  }

  async verifyCommentIdempotency(): Promise<void> {
    const res=await this.fetchWithTimeout(`${this.baseUrl}/api/health`,{headers:this.headers(false)})
    if(!res.ok)throw new Error(`task_comment_capability_failed:${res.status}`)
    const body=await res.json().catch(()=>null)
    const capability=body?.capabilities?.comment_idempotency
    if(capability?.schema!=='taskboard.comment-idempotency.v1' || capability.header!=='Idempotency-Key' || capability.key_format!=='sha256-lower-hex')throw new Error('task_comment_idempotency_unsupported')
    this.commentIdempotencyRequired=true
  }

  private commentReceiptMarker(deliveryId: string): string {
    // SHA-256 receipts and their markdown envelope are wire-format invariants.
    if (!/^[a-f0-9]{64}$/.test(deliveryId)) throw new Error('task_comment_delivery_id_invalid')
    return `<!-- alloyium-oneshot-notice:${deliveryId} -->`
  }

  /** Read durable delivery history; an outage or incomplete read must never imply absence. */
  async hasCommentReceipt(taskId: number, agent: string, deliveryId: string): Promise<boolean> {
    const marker = this.commentReceiptMarker(deliveryId)
    const read = await this.fetchWithTimeout(`${this.baseUrl}/api/tasks/${taskId}/comments`, { headers: this.headers(false) })
    if (!read.ok) throw new Error(`task_comment_reconcile_failed:${read.status}`)
    const body = await read.json()
    const rows = Array.isArray(body) ? body : body?.comments ?? body?.data ?? body?.items
    // An incomplete/unknown response cannot establish absence of a durable receipt.
    if (!Array.isArray(rows) || rows.some((row) => typeof row?.content !== 'string') || body?.has_more || body?.next || body?.next_cursor
      || (typeof body?.total === 'number' && body.total > rows.length)) {
      throw new Error('task_comment_reconcile_incomplete')
    }
    return rows.some((row) => {
      if (row?.agent !== agent) return false
      // The leading wire-format receipt owns the comment. Worker text may contain another
      // job's marker in comments written before escaping; it cannot prove that job's delivery.
      const leading = /^<!-- alloyium-oneshot-notice:[a-f0-9]{64} -->/.exec(row.content)
      // Legacy suffixes are indistinguishable from unescaped worker reasons, including
      // receipt-less pre-upgrade comments. They cannot establish delivery of another job.
      return leading?.[0] === marker
    })
  }

  /** Reconcile delivery receipts with taskboard before retrying a potentially committed POST. */
  async postComment(taskId: number, agent: string, content: string, deliveryId?: string, operationId?: string): Promise<void> {
    // This prefix is reserved by the receipt wire format, including malformed markers.
    // Escape every occurrence in untrusted text, even on writes without a delivery receipt,
    // before adding the authoritative envelope. Keep the quoted text readable for diagnosis.
    content = content.replaceAll('<!-- alloyium-oneshot-notice:', '&lt;!-- alloyium-oneshot-notice:')
    let marker = ''
    if (deliveryId !== undefined) {
      marker = this.commentReceiptMarker(deliveryId)
      if (await this.hasCommentReceipt(taskId, agent, deliveryId)) return
      // Place the receipt before untrusted text so body truncation cannot destroy reconciliation.
      content = `${marker}\n\n${content}`
    }
    const safeContent = sanitizeUntrustedText(content, 8_000)
    // Never silently truncate the receipt: a successful write without it cannot be reconciled.
    if (marker && !safeContent.startsWith(marker)) throw new Error('task_comment_delivery_receipt_truncated')
    const payload = { agent: TOKEN_RE.test(agent) ? agent : 'taskboard-dispatcher', content: safeContent }
    const key=createHash('sha256').update(JSON.stringify(['taskboard-comment:v1',taskId,payload.agent,operationId??payload.content])).digest('hex')
    const res = await this.fetchWithTimeout(`${this.baseUrl}/api/tasks/${taskId}/comments`, {
      method: 'POST',
      headers: {...this.headers(),'Idempotency-Key':key},
      body: JSON.stringify(payload),
    })
    if (!res.ok) throw new Error(`task_comment_failed:${res.status}`)
    if(this.commentIdempotencyRequired && res.headers.get('Idempotency-Key')!==key)throw new Error('task_comment_idempotency_echo_missing')
  }

  async submitReview(reviewRequestId: number, roleKey: string, submission: TaskboardReviewSubmission): Promise<TaskboardReviewWritebackResult> {
    const role = canonicalReviewRole(roleKey)
    if (!role) return { action: 'conflict', reason: 'server_conflict', status: 400 }
    const token = reviewTokenForRole(role, this.reviewTokens)
    if (!token) return { action: 'blocked', reason: 'missing_role_credential', role }
    let res: Response
    try {
      res = await this.fetchWithTimeout(`${this.baseUrl}/api/v2/review-requests/${reviewRequestId}/reviews`, {
        method: 'POST',
        headers: this.headersWithToken(token),
        body: JSON.stringify({
          verdict: submission.verdict,
          // Omit commit_sha entirely when commit-less (server rejects empty string, accepts absent).
          ...(submission.commit_sha ? { commit_sha: submission.commit_sha } : {}),
          findings_md: submission.findings_md ?? '',
          findings: submission.findings ?? [],
        }),
      })
    } catch {
      return { action: 'failed', reason: 'transport_failure' }
    }
    if (!res.ok) {
      if (res.status === 409) {
        // A conflict response is advisory only and may be partial or attacker-controlled. Resolve
        // duplicates exclusively through authenticated canonical request + review readback.
        return this.readCanonicalDuplicateReview(reviewRequestId, role, submission, token)
      }
      return { action: 'failed', reason: 'server_failure', status: res.status }
    }
    const body = await res.json().catch(() => null)
    const reviewId = numberOrNull((body as any)?.id) ?? stringValue((body as any)?.id)
    return {
      action: 'submitted',
      verdict: submission.verdict,
      ...(reviewId != null ? { review_id: reviewId } : {}),
    }
  }

  private async readCanonicalDuplicateReview(
    reviewRequestId: number,
    role: string,
    submission: TaskboardReviewSubmission,
    token: string,
  ): Promise<TaskboardReviewWritebackResult> {
    let requestRes: Response
    let reviewsRes: Response
    try {
      requestRes = await this.fetchWithTimeout(`${this.baseUrl}/api/v2/review-requests/${reviewRequestId}`, {
        headers: this.headersWithToken(token, false),
      })
      reviewsRes = await this.fetchWithTimeout(`${this.baseUrl}/api/v2/review-requests/${reviewRequestId}/reviews`, {
        headers: this.headersWithToken(token, false),
      })
    } catch {
      return { action: 'failed', reason: 'transport_failure' }
    }
    if (!requestRes.ok || !reviewsRes.ok) {
      return { action: 'failed', reason: 'server_failure', status: !requestRes.ok ? requestRes.status : reviewsRes.status }
    }
    const requestBody = await requestRes.json().catch(() => null)
    const request = recordFromKeys(requestBody, ['review_request', 'request', 'data']) ?? objectRecord(requestBody)
    if (
      numberOrNull(request?.id) !== reviewRequestId ||
      canonicalReviewRole(stringValue(request?.role_key) ?? stringValue(request?.reviewer_role_key)) !== role ||
      !canonicalRequestCommitMatches(request, submission)
    ) {
      return { action: 'conflict', reason: 'server_conflict', status: 409 }
    }
    const reviewsBody = await reviewsRes.json().catch(() => null)
    const reviews = rowsFromValue(reviewsBody, ['reviews', 'items', 'data'])
    const candidate = reviews.find((review) => canonicalDuplicateReviewMatches(
      review,
      reviewRequestId,
      role,
      submission,
    ))
    const reviewId = numberOrNull(candidate?.id) ?? stringValue(candidate?.id)
    if (reviewId == null) return { action: 'conflict', reason: 'server_conflict', status: 409 }
    return { action: 'idempotent', verdict: submission.verdict, review_id: reviewId }
  }

  async getReviewTicket(taskId: number): Promise<ReviewTicket> {
    const response = await this.fetchWithTimeout(`${this.baseUrl}/api/tasks/${taskId}`, {headers:this.headers(false)})
    if (!response.ok) throw Error('review_brief_ticket_unavailable')
    const task = await response.json() as any
    return {id:task.id, title:task.title, description:task.description, source_ref:task.source_ref}
  }

  /**
   * Read the implementation agent's canonical ID for the trusted intake receipt.
   * Taskboard display labels and temporary reviewer assignments cannot identify the owner.
   */
  async getTaskVerdictAssignment(taskId: number): Promise<string | null> {
    const response = await this.fetchWithTimeout(`${this.baseUrl}/api/tasks/${taskId}`, { headers: this.headers(false) })
    if (!response.ok) throw Error('verdict_assignment_task_unavailable')
    return taskAssignmentAgentId(await response.json())
  }

  async getTaskCommitSha(taskId: number): Promise<string | null> {
    const path = `/api/v2/tasks/${taskId}/gate-state`
    const res = await this.fetchWithTimeout(`${this.baseUrl}${path}`, { headers: this.headersForPath(path, false) })
    if (!res.ok) return null
    const body = await res.json().catch(() => null)
    return stringValue((body as any)?.latest_commit_sha) ?? null
  }

  async intakeReleaseReviews(target: import('./taskboard_release_flow.ts').ReleaseTarget, binding: Pick<import('./taskboard_release_sources.ts').IntakeBinding,'task'>, policy: import('./taskboard_release_flow.ts').ReleasePolicy): Promise<boolean> {
    if (!this.token || !this.v2Token) throw Error('release_intake_credentials_unavailable')
    return requestReleaseReviews(async (method,path,body) => {
      const response = await this.fetchWithTimeout(`${this.baseUrl}${path}`,{method,headers:this.headersForPath(path,body !== undefined),...(body === undefined ? {} : {body:JSON.stringify(body)})})
      if (!response.ok) throw Error(`release_intake_http_${response.status}`)
      return response.json()
    },target,binding,policy)
  }

  async renewReleaseReviews(target: import('./taskboard_release_flow.ts').ReleaseTarget, head: string, policy: import('./taskboard_release_flow.ts').ReleasePolicy): Promise<boolean> {
    const response = await this.fetchWithTimeout(`${this.baseUrl}/api/tasks/${target.task}`, {headers:this.headers(false)})
    if (!response.ok) throw Error('review_renewal_task_unavailable')
    const task = await response.json() as any
    const ref = /\/([A-Za-z0-9_.-]+)\/([A-Za-z0-9_.-]+)\/pulls?\/(\d+)(?:$|[?#\s])/.exec(task.source_ref ?? '')
    if (!ref || `${ref[1]}/${ref[2]}` !== target.repo || Number(ref[3]) !== target.pr || task.latest_commit_sha !== head || task.status !== 'Review') return false
    // Reuse the current cycle. Forced transitions supersede work admitted by discovery.
    return this.intakeReleaseReviews({...target,head},{task:target.task},policy)
  }

  async reviewReceiptMatches(key: import('./taskboard_oneshot_review.ts').ReviewKey, spec: import('./taskboard_oneshot_review.ts').OneshotReviewSpec): Promise<boolean> {
    if (!this.v2Token) throw Error('review_request_token_unavailable')
    const response = await this.fetchWithTimeout(`${this.baseUrl}/api/v2/review-requests/${key.requestId}`, {headers:this.headersForPath('/api/v2/',false)})
    if (!response.ok) throw Error('review_request_unavailable')
    const body = await response.json()
    const r = recordFromKeys(body,['review_request','request','data']) ?? objectRecord(body)
    return r?.id === key.requestId && r.task_id === key.taskId && r.role_key === key.role && r.commit_sha === key.head
      && `${r.repo_owner}/${r.repo_name}` === spec.repo && r.pr_number === Number(spec.pr)
  }

  async releaseReviewsReady(target: import('./taskboard_release_flow.ts').ReleaseTarget, policy: import('./taskboard_release_flow.ts').ReleasePolicy): Promise<boolean> {
    if (!this.v2Token) throw Error('release_review_token_unavailable')
    const rows = await listAllCursors(async (_method, path) => {
      const response = await this.fetchWithTimeout(`${this.baseUrl}${path}`, {headers:{Authorization:`Bearer ${this.v2Token}`}})
      if (!response.ok) throw Error(`release_review_http_${response.status}`)
      const body = await response.json()
      return body
    }, `/api/v2/tasks/${target.task}/review-requests`, policy)
    const rolesReady = ['code-reviewer','security-auditor'].every(role => {
      const matching = rows.filter(r => r.role_key === role && r.commit_sha === target.head && `${r.repo_owner}/${r.repo_name}` === target.repo && r.pr_number === target.pr)
        .sort((a,b) => Number(b.id) - Number(a.id))
      return matching[0]?.status === 'satisfied'
    })
    if (!rolesReady) return false
    const gateResponse = await this.fetchWithTimeout(`${this.baseUrl}/api/v2/tasks/${target.task}/gate-state`,{headers:{Authorization:`Bearer ${this.v2Token}`}})
    if (!gateResponse.ok) throw Error(`release_gate_http_${gateResponse.status}`)
    const gate = await gateResponse.json() as any
    return gate.task_id === target.task && gate.ready === true && gate.latest_commit_sha === target.head
  }

  async getTaskBlockingStatus(taskId: number): Promise<boolean> {
    const path = `/api/tasks/${taskId}`
    const response = await this.fetchWithTimeout(`${this.baseUrl}${path}`, { headers: this.headersForPath(path, false) })
    if (!response.ok) throw Error('dependency_preflight_unavailable')
    const body = await response.json() as any
    if (typeof body?.is_blocked !== 'boolean') throw Error('dependency_preflight_invalid')
    return body.is_blocked
  }

  private headers(json = true): HeadersInit {
    return {
      ...(json ? { 'Content-Type': 'application/json' } : {}),
      ...(this.token ? { Authorization: `Bearer ${this.token}` } : {}),
    }
  }

  private headersForPath(path: string, json = true): HeadersInit {
    const token = path.startsWith('/api/v2/') ? this.v2Token : this.token
    return {
      ...(json ? { 'Content-Type': 'application/json' } : {}),
      ...(token ? { Authorization: `Bearer ${token}` } : {}),
    }
  }

  private headersWithToken(token: string, json = true): HeadersInit {
    return {
      ...(json ? { 'Content-Type': 'application/json' } : {}),
      Authorization: `Bearer ${token}`,
    }
  }
}

/** The moving parts the `oneshot-queue` delivery mode runs on. */
/** Ticket 13283: the review route decision and the one-shot review intake. */
export type OneshotReviewRouting = {
  peer?(event: TaskboardEventEnvelope): Promise<string | null>
  decide(event: TaskboardEventEnvelope): Promise<ReviewRouteDecision>
  dispatch(input: ReviewDispatchInput): Promise<ReviewDispatchResult>
}

/**
 * Route one review request by the signed config (13283).
 *
 * @returns null for the Codex route (the existing path continues), or the dispatch result. An
 *   unknown or unusable route alerts (log line and one ticket comment) and never dispatches; the
 *   event is not marked, so it dispatches after the config is repaired.
 */
async function routeReviewRequest(event: TaskboardEventEnvelope, deps: ProcessTaskboardEventDeps,
  key: string): Promise<ProcessTaskboardEventResult | null> {
  let decision: ReviewRouteDecision
  try { decision = await deps.reviewRouting!.decide(event) }
  catch { return reviewRouteFailure(event, deps, 'review_route_config_unavailable', false) }
  if (decision.route === 'codex') return null
  if (decision.route === 'unknown') return reviewRouteFailure(event, deps, decision.reason, true)
  const binding = reviewDispatchBinding(event), requestId = reviewRequestId(event), taskId = event.scope.task_id
  if (taskId == null || requestId == null) return reviewRouteFailure(event, deps, 'review_binding_incomplete', true)
  const result = await deps.reviewRouting!.dispatch({ taskId, projectId: event.scope.project_id, requestId, role: reviewRoleKey(event) ?? '', eventId: event.event_id,
    repo: binding?.repoOwner && binding.repoName ? `${binding.repoOwner}/${binding.repoName}` : null,
    pr: binding?.prNumber ?? null, commitSha: binding?.commitSha ?? null, decision })
  if (!result.ok) return reviewRouteFailure(event, deps, result.error, !result.retryable)
  if (deps.idempotency) await deps.idempotency.mark(key)
  if (!result.duplicate && deps.runs?.postComment) {
    const moved = result.refrozenFrom ? ` The head moved from ${result.refrozenFrom.slice(0, 12)}; the review is re-frozen at the current head.` : ''
    await deps.runs.postComment(taskId, ONESHOT_REQUESTER,
      `Review ${result.spec.role} queued on the one-shot queue: head ${result.head.slice(0, 12)}, endpoint ${decision.endpoint}, intake ${result.entryId}.${moved}`,
      // The fourth argument is the receipt delivery id; this comment keeps its 13283 operation id.
      undefined,
      createHash('sha256').update(`oneshot-review-intake:${result.entryId}`).digest('hex')).catch(() => {})
  }
  return { action: 'sent', event_id: event.event_id, target: oneshotDispatchedAgentId(decision.endpoint), job_id: jobIdForEvent(event),
    message_id: result.entryId, delivery: 'oneshot-queue' }
}

async function reviewRouteFailure(event: TaskboardEventEnvelope, deps: ProcessTaskboardEventDeps, reason: string,
  alert: boolean): Promise<ProcessTaskboardEventResult> {
  const taskId = event.scope.task_id
  if (alert) {
    deps.log?.(`review_route_alert event=${event.event_id} task=${taskId ?? 'none'} reason=${reason}`)
    if (taskId != null && deps.runs?.postComment) {
      await deps.runs.postComment(taskId, ONESHOT_REQUESTER,
        `Review request ${reviewRequestId(event) ?? '(unknown)'} (${reviewRoleKey(event) ?? 'unknown role'}) needs attention: ${reason}. Verify the signed route and canonical request state. This event remains retryable.`,
        undefined,
        createHash('sha256').update(`review-route-alert:${event.event_id}:${reason}`).digest('hex')).catch(() => {})
    }
  }
  return { action: 'dispatch_failed', event_id: event.event_id, target: 'review-route', job_id: jobIdForEvent(event), error: reason }
}

export function terminalOneshotProfile(profile: unknown, execution: { backend: string; effort?: string }): string {
  const persona = typeof profile === 'string' ? /^oneshot:[^:]+:[^:]+:(architect|developer)$/.exec(profile)?.[1] : undefined
  return `oneshot:${execution.backend}:${execution.effort || 'provider-default'}${persona ? ':' + persona : ''}`
}

export type OneshotDispatcherWiring = {
  intake: OneshotIntakeClient
  awaitWatchdog: OneshotAwaitWatchdog
  results: OneshotResultsConsumer
  timeoutNotices: OneshotTimeoutNoticeLedger
  reviewRouting?: OneshotReviewRouting
}

/**
 * The run-store writes the queue mode performs: read the owning run, comment, settle.
 *
 * `findByTask` is required here rather than optional because in queue mode it is the only way any
 * terminal state gets written; a store without it cannot run this mode at all.
 */
export type OneshotDispatcherRunStore = TaskboardRunStore & {
  findByTask(taskId: number): Promise<AgentRunRecord | null>
  update(runId: number, update: Record<string, unknown>): Promise<void>
  postComment(taskId: number, agent: string, content: string, deliveryId?: string, operationId?: string): Promise<void>
  /** Durable receipt lookup for stores that reconcile potentially committed comment writes. */
  hasCommentReceipt?(taskId: number, agent: string, deliveryId: string): Promise<boolean>
}

/**
 * The intermediate `status` writes the taskboard's agent-run state machine requires between a
 * pre-`running` run row and any terminal status.
 *
 * The live taskboard (moltdev-taskboard `app.py`, `AGENT_RUN_TRANSITIONS`) allows only:
 *
 *   queued      -> dispatching | cancelled | duplicate_suppressed
 *   dispatching -> preflight_failed | spawning | config_invalid | cancelled
 *   spawning    -> running | failed | endpoint_failed | spawning
 *   running     -> every terminal status except duplicate_suppressed
 *
 * In queue mode the run row sits on `spawning` from the intake until the result arrives — no A2A
 * reply ever moves it — and a dispatcher that crashed between the intake XADD and the `spawning`
 * PATCH leaves it on `dispatching`. A direct terminal write from `spawning` is a 422 under the
 * map above except to `failed`, and that 422 held ticket #12100's result comment hostage on
 * every sweep. So a settle first walks the row to `running` — one write from `spawning`, two from
 * `dispatching`, three from `queued`, in that order — and only then writes the terminal status,
 * which is legal out of `running`.
 *
 * A row already on `running` — or on a state this dispatcher never writes — needs no walk: the
 * terminal write goes out directly, and a refused write is classified by the caller as retryable
 * or not. Every non-terminal state a row can be read in (`queued`, `dispatching`, `spawning`,
 * `running`) is covered, so a settle never sends a transition the machine forbids; a target the
 * walk cannot reach is the caller's non-retryable path, never a guessed PATCH (#12024 r13 CR
 * finding 3 — `queued` used to return `[]`, which is the same direct-terminal 422 this PR removes).
 *
 * @param current The run row's current status, as last read.
 * @returns The statuses to write, in order, before the terminal write; empty when the row is
 *   already in a state the terminal write can reach.
 */
export function oneshotRunSettleSteps(current: string | null | undefined): string[] {
  const status = String(current ?? '').trim().toLowerCase()
  const steps: Record<string, string[]> = {
    // The shape before the dispatch: `queued` reaches ONLY `dispatching`, so the walk takes the
    // whole chain rather than the direct terminal write the machine refuses.
    queued: ['dispatching', 'spawning', 'running'],
    // The crash shape: the intake reached the queue, but the `spawning` PATCH never did.
    dispatching: ['spawning', 'running'],
    // The normal queue-mode shape: the intake wrote `spawning` and nothing moves the row until
    // the settle does.
    spawning: ['running'],
  }
  return steps[status] ?? []
}

/**
 * Build the `oneshot-queue` half of the dispatcher from one environment snapshot.
 *
 * Extracted out of `main()` because the wiring itself is what broke: the consumer read
 * `TASKBOARD_DISPATCH_ONESHOT_COMMENTED_TTL_SEC` from its own `opts.env`, but `main()` passed
 * neither `env` nor `commentedTtlSec`, so the operator knob did nothing and no consumer-level
 * test could see it. Constructing the whole mode here — env, run store and Redis factory all
 * injected — makes the wiring itself assertable.
 *
 * @param opts.env Environment snapshot (the dispatcher's own `process.env` in production).
 * @param opts.runStore Taskboard run store that receives comments and settle writes.
 * @param opts.log Log sink; defaults to stderr with the dispatcher prefix.
 * @param opts.clientFactory Redis connection factory; defaults to a resilient Redis client per role.
 * @param opts.intakeLedger Test override. Managed deployments use atomic Redis acceptance receipts.
 * @param opts.branchLister Fresh remote branch/head lookup; injectable for isolated tests.
 * @param opts.now Clock override for tests.
 * @returns The intake client, await watchdog and results consumer, wired to each other.
 * @throws Error `oneshot_queue_redis_url_required` when the queue Redis is not pinned.
 */
export function createOneshotDispatcherWiring(opts: {
  env: Record<string, string | undefined>
  runStore: OneshotDispatcherRunStore
  log?: (message: string) => void
  clientFactory?: OneshotRedisClientFactory
  repoResolver?: TaskboardProjectRepoResolver
  intakeLedger?: OneshotIntakeLedger
  /** Independent reviewed bootstrap only; absent keeps carriers disabled. */
  carrierResults?: {handle(event: import('./taskboard_oneshot_queue.ts').OneshotResultEvent): Promise<{ack:boolean;outcome:string;detail:string}>;isKey(key:string|undefined):boolean}
  branchLister?: OneshotBranchLister | null
  now?: () => number
  runtimeConfig?: OneshotRuntimeConfig | null
  /** Live Forgejo deadline for source-pin verification (signed reliability row). */
  httpDeadlineMs?: () => Promise<number>
}): OneshotDispatcherWiring {
  const env = opts.env
  const runStore = opts.runStore
  const log = opts.log ?? ((message: string) => console.error(`[a2a-taskboard-dispatcher] ${message}`))
  const oneshotRedis = resolveOneshotRedisUrl(env)
  if (!oneshotRedis.ok) {
    throw new Error(
      `${oneshotRedis.error}: TASKBOARD_DISPATCH_ONESHOT_REDIS_URL must be set explicitly when `
      + 'TASKBOARD_DISPATCH_DELIVERY=oneshot-queue (dev fleet: redis://192.0.2.45:16379). '
      + 'The A2A bus REDIS_URL is NOT the queue Redis and is never used as a fallback: an intake '
      + 'pushed to the wrong Redis looks dispatched and never runs.',
    )
  }
  // Two connections: the intake XADD (and the watchdog's non-blocking scans) never share a
  // socket with the results consumer's `XREADGROUP … BLOCK`.
  const oneshotBuses = createOneshotRedisClients(oneshotRedis.url, opts.clientFactory ?? bunRedisClientFactory)
  const runtimeConfig = opts.runtimeConfig === undefined
    ? taskboardRuntimeConfigResolver(env)
    : opts.runtimeConfig
  // One TTL for every dedupe marker this mode writes to the shared bus: the commented-result set
  // and the await-timeout notice set. Read from the operator knob, not left at the compiled
  // default, or `TASKBOARD_DISPATCH_ONESHOT_COMMENTED_TTL_SEC` silently does nothing.
  const commentedTtlSec = oneshotTtlSec(
    env.TASKBOARD_DISPATCH_ONESHOT_COMMENTED_TTL_SEC,
    ONESHOT_COMMENTED_TTL_SEC_DEFAULT,
  )
  const executionResolver = deploymentContractRequired(env)
    ? runtimeConfigResolverFromRedis({ get: key => oneshotBuses.intake.send('GET', [key]) }, env) : null
  const intake = new OneshotIntakeClient({
    redis: oneshotBuses.intake,
    env,
    ...(env.TASKBOARD_DISPATCH_VERDICT_ENVIRONMENT?.trim() && runStore.getTaskVerdictAssignment
      ? { readOriginAgent: (taskId: number) => runStore.getTaskVerdictAssignment!(taskId) } : {}),
    ...(opts.repoResolver ? { repoResolver: opts.repoResolver } : {}),
    ...(opts.intakeLedger ? { ledger: opts.intakeLedger }
      : deploymentContractRequired(env) ? {ledger:new RedisOneshotIntakeLedger(oneshotBuses.intake, receiptTtlSec(env))} : {}),
    ...(opts.branchLister !== undefined ? { branchLister: opts.branchLister } : {}),
    ...(opts.httpDeadlineMs ? { httpDeadlineMs: opts.httpDeadlineMs } : {}),
    runtimeConfig,
    ...(deploymentContractRequired(env) ? { executionResolver: request => resolveOneshotExecution({
      resolver: executionResolver,
      agentId: env.A2A_AGENT_ID ?? ONESHOT_REQUESTER, projectId: request.projectId,
      taskId: request.taskId, epicId: request.epicId,
      explicit: request.task?.execution,
    }) } : {}),
  })
  // The notice marker is scored by notice time, so it shares the watchdog's clock: two structures
  // whose per-member deadlines are judged by different clocks could not be compared at all.
  const timeoutNotices = new OneshotTimeoutNoticeLedger({
    redis: oneshotBuses.intake,
    ttlSec: commentedTtlSec,
    ...(opts.now ? { now: opts.now } : {}),
    log,
    runtimeConfig,
  })

  // The durable outbox retries independently of awaits, including during config outages.
  const deliverTimeoutNotice = async (taskId: number, intakeEntryId: string | null | undefined,
    kind: OneshotTimeoutNoticeKind = 'timeout'): Promise<void> => {
    try {
      await timeoutNotices.deliverNotice(taskId, intakeEntryId,
        (taskId, agent, content, deliveryId) => runStore.postComment(taskId, agent, content, deliveryId), kind)
    } catch {
      log(`oneshot_notice_delivery_deferred task=${taskId} kind=${kind}`)
    }
  }

  /**
   * Release a ticket's intake ledger entry so a re-move can push a fresh build.
   *
   * `expectedEntryId` is the intake id of the build that just ended (the run row's
   * `dispatch_message_id`). Passing it makes the release compare-and-clear: when the ledger already
   * holds a DIFFERENT id, a newer intake is armed for this ticket, and erasing it would both lose
   * the id the dispatcher has already commented and let a third intake through for a live build.
   * Omit it only when no run row survived to name the build.
   *
   * Never fatal to the caller: the terminal write already happened, and a ledger that will not
   * clear costs a retry of the documented re-move, not a lost result.
   */
  const releaseIntake = async (input: {
    taskId: number
    reason: string
    expectedEntryId?: string | null
  }): Promise<void> => {
    const { taskId, reason } = input
    try {
      if (await intake.clearTask(taskId, input.expectedEntryId ?? null)) {
        log(`oneshot_intake_released task=${taskId} reason=${reason}`)
      } else if (input.expectedEntryId) {
        log(`oneshot_intake_release_skipped task=${taskId} reason=${reason} expected=${input.expectedEntryId}`)
      }
    } catch (error) {
      log(`oneshot_intake_release_failed task=${taskId} reason=${reason} error=${error instanceof Error ? error.message : 'unknown'}`)
    }
  }

  const awaitWatchdog = new OneshotAwaitWatchdog({
    redis: oneshotBuses.intake,
    answerTimeoutMs: envInt(
      env.TASKBOARD_DISPATCH_ONESHOT_ANSWER_TIMEOUT_MS,
      ONESHOT_ANSWER_TIMEOUT_MS_DEFAULT,
    ),
    sweepMs: envInt(env.TASKBOARD_DISPATCH_ONESHOT_AWAIT_SWEEP_MS, ONESHOT_AWAIT_SWEEP_MS_DEFAULT),
    ...(opts.now ? { now: opts.now } : {}),
    log,
    beforeSweep: () => timeoutNotices.retryPending((taskId, agent, content, deliveryId) => runStore.postComment(taskId, agent, content, deliveryId)),
    onTimeout: async ({ taskId, intakeEntryId, waitedMs }) => {
      // Live outbox replay may have completed a retained refusal before this hook ran.
      if (await timeoutNotices.delivered(taskId, intakeEntryId, 'settlement-refusal')) return
      // The outbox already records a permanent refusal. Retrying its notice must not
      // repeat settlement or touch a newer run that took the old run's place.
      const pendingRefusalKind = await timeoutNotices.pendingSettlementRefusalKind(taskId, intakeEntryId)
      if (pendingRefusalKind) {
        await deliverTimeoutNotice(taskId, intakeEntryId, pendingRefusalKind)
        return
      }
      // Persist the notice before settlement: a successful terminal write removes the active
      // row from findByTask, but a failed comment must still retry across dispatcher restarts.
      const pendingNotice = await timeoutNotices.pendingNotice(taskId, intakeEntryId)
      if (pendingNotice) {
        await deliverTimeoutNotice(taskId, intakeEntryId)
      }
      const run = await runStore.findByTask(taskId)
      if (!run?.id) {
        log(`oneshot_await_already_settled task=${taskId}`)
        // #12024 r11 SA finding (MEDIUM): this release used to be unconditional on the argument
        // that "no run row survived to name a build". The MEMBER names one. The timed-out member
        // carries the intake entry id the await was armed for, and that is exactly the id the
        // release has to compare against: clearing blind erased whatever the ledger held, which on
        // a stale member is the LIVE build's intake — the dispatcher then keeps a commented id it
        // no longer tracks and the next In-Progress redelivery pushes a third intake onto a build
        // that is already running. Release the generation that timed out, and when the member
        // carries no generation at all, release nothing: an undetermined release is the one this
        // dispatcher cannot justify.
        if (!intakeEntryId) {
          log(`oneshot_intake_release_undetermined task=${taskId} reason=await_settled detail=member_names_no_generation`)
          return
        }
        await releaseIntake({ taskId, reason: 'await_settled', expectedEntryId: intakeEntryId })
        return
      }
      const intakeId = oneshotIntakeEntryId(run.dispatch_message_id) ?? oneshotIntakeEntryId(run.session_id)
      // #12024 r10 CR finding (HIGH): the member that timed out NAMES the generation it waits on,
      // and this hook has to act on that generation and no other. When the timed-out intake is not
      // the one the run row now points at, this await is stale — a member that survived a swallowed
      // clearOtherGenerations() error, the scan cap, a failed track() for the new build, or the
      // r10 re-arm resurrection — and acting on it released the LIVE build's intake ledger entry
      // and stamped `oneshot_no_result` on the LIVE run row. The next In-Progress redelivery then
      // passed the ledger check and pushed a second concurrent build onto a branch already being
      // built. Do nothing to the live generation: log it and let the sweep drop this member. Only
      // a PROVEN difference counts — when either side is not a stream id the order cannot be
      // established, and a run row carrying a legacy or foreign id must keep the timeout
      // behaviour it was written under rather than go silently unbounded.
      const generationOrder = compareOneshotStreamIds(intakeEntryId, intakeId)
      if (generationOrder != null && generationOrder !== 0) {
        log(`oneshot_await_timeout_stale task=${taskId} run=${run.id} timed_out=${intakeEntryId} live=${intakeId}`)
        return
      }
      // The generation this hook is allowed to touch: the one the member named, falling back to the
      // run row only when the member carries no generation (a bare pre-generation member).
      const timedOutEntryId = intakeEntryId ?? intakeId
      const noticePosted = await timeoutNotices.delivered(taskId, intakeEntryId)
      const content = oneshotAwaitTimeoutComment({
        taskId, waitedMs: awaitWatchdog.timeoutMs, answerTimeoutMs: awaitWatchdog.timeoutMs, intakeId: timedOutEntryId,
      })
      if (!noticePosted) await timeoutNotices.prepareNotice(taskId, intakeEntryId, content)
      // Release before attempting settlement so even a refused update permits the re-move.
      await releaseIntake({ taskId, reason: 'await_timeout', expectedEntryId: timedOutEntryId })
      let settlementError: string | undefined
      let retryableError: unknown
      try {
        for (const step of oneshotRunSettleSteps(run.status)) {
          await runStore.update(run.id, { status: step })
        }
        await runStore.update(run.id, {
          status: 'failed',
          failure_class: 'oneshot_no_result',
          failure_detail: `no oneshot result within ${Math.round(waitedMs / 60_000)} minutes (bound ${Math.round(awaitWatchdog.timeoutMs / 60_000)} minutes)`,
        })
      } catch (error) {
        if (isOneshotSettleNonRetryable(error)) {
          settlementError = await oneshotSettlementErrorText(error, runtimeConfig)
          log(`oneshot_await_run_settle_unrecoverable task=${taskId} run=${run.id} error=${settlementError}`)
        } else {
          retryableError = error
        }
      }
      // Redis retention can end while transient settlement retries are still outstanding.
      // Before attaching a new diagnosis to the timeout receipt, consult its durable history.
      // A failed read throws and keeps the await armed; it must never mean "not delivered".
      const timeoutReceiptDelivered = !noticePosted && !pendingNotice && settlementError !== undefined
        && await runStore.hasCommentReceipt?.(taskId, ONESHOT_REQUESTER,
          timeoutNotices.deliveryReceipt(taskId, intakeEntryId))
      if (noticePosted || pendingNotice || timeoutReceiptDelivered) {
        // A prepared payload may already have landed while its completion write failed.
        // Keep that receipt's content stable; a later refusal gets its own notice kind.
        if (noticePosted) log(`oneshot_await_timeout_notice_suppressed task=${taskId} run=${run.id}`)
        if (settlementError !== undefined && !await timeoutNotices.delivered(taskId, intakeEntryId, 'settlement-refusal')) {
          const diagnosis = `Agent-run settlement failed for intake \`${timedOutEntryId ?? 'legacy'}\`: \`${settlementError}\`.\n`
            + 'The timeout was already reported, but settlement is now permanently refused. Operator action: inspect the ticket\'s agent run and repair its state or claim before retrying.'
          await timeoutNotices.prepareNotice(taskId, intakeEntryId, diagnosis, 'settlement-refusal')
          await deliverTimeoutNotice(taskId, intakeEntryId, 'settlement-refusal')
        }
      } else {
        const notice = settlementError !== undefined
          ? `${content}\n\nAgent-run settlement failed: \`${settlementError}\`.\nThe run row could not be settled. Operator action: inspect the ticket's agent run and repair its state or claim before retrying.`
          : content
        await timeoutNotices.prepareNotice(taskId, intakeEntryId, notice, 'timeout', settlementError !== undefined)
        await deliverTimeoutNotice(taskId, intakeEntryId)
      }
      if (retryableError) throw retryableError
    },
  })

  const review = createOneshotReviewWiring({env, runStore, executionResolver, intakeRedis: oneshotBuses.intake, commentedTtlSec, log, httpDeadlineMs: async () => envInt(env.TASKBOARD_DISPATCH_HTTP_TIMEOUT_MS, TASKBOARD_HTTP_TIMEOUT_MS_DEFAULT)})
  // The verdict owner binding producer: wired only when the deployment names the
  // verdict environment (the same value as the event consumer's `verdict.environment`). The
  // producer reads the accepted intake receipt from THIS dispatcher's queue ledger, verifies the
  // published PR natively, and registers the task's authorized enrolled assignment — never the
  // constant queue requester, never an arbitrary result field. Absent/unset: the lane stays off
  // and the result path is unchanged.
  let verdictBinding: ((input: { taskId: number, prUrl: string | undefined, intakeEntryId: string | null, jobId: string }) => Promise<unknown>) | undefined
  const verdictEnvironment = env.TASKBOARD_DISPATCH_VERDICT_ENVIRONMENT?.trim() ?? ''
  if (verdictEnvironment !== '') {
    try {
      const verdictBindings = new VerdictBindings({ call: (command, args) => oneshotBuses.intake.send(command, args) })
      const receiptLedger = new RedisOneshotIntakeLedger(oneshotBuses.intake, receiptTtlSec(env))
      const deadlineMs = envInt(env.TASKBOARD_DISPATCH_HTTP_TIMEOUT_MS, TASKBOARD_HTTP_TIMEOUT_MS_DEFAULT)
      verdictBinding = createDelegatedVerdictBinding({
        bindings: verdictBindings,
        environment: verdictEnvironment,
        actor: env.TASKBOARD_DISPATCH_VERDICT_ACTOR?.trim() || ONESHOT_REQUESTER,
        readReceipt: async (taskId, intakeEntryId) => {
          const receipt = await receiptLedger.readRetained(oneshotIdempotencyKey(taskId), intakeEntryId)
          const spec = receipt?.spec
          if (typeof spec?.repo !== 'string' || typeof spec.task !== 'string'
            || typeof spec.branch !== 'string' || typeof spec.base !== 'string') return null
          return { repo: spec.repo, task: spec.task, branch: spec.branch, base: spec.base, originAgentId: spec.origin_agent_id }
        },
        readOpenPull: async (repo, pr, facts) => {
          const state = await readPullRequestState({ repo, pr }, { env, deadlineMs })
          return state.ok && state.open && !state.draft && state.headRepo === repo
            && state.headRef === facts.branch && state.base === facts.base
        },
        readAssignment: async taskId => (await runStore.getTaskVerdictAssignment?.(taskId)) ?? null,
        log,
      })
      log(`verdict_binding_wired environment=${verdictEnvironment}`)
    } catch (error) {
      log(`verdict_binding_wiring_failed:${error instanceof Error ? error.message : 'unknown'}`)
    }
  }
  const results = new OneshotResultsConsumer({
    ...(verdictBinding ? { verdictBinding } : {}),
    ...(opts.carrierResults ? {carrierResults: event => opts.carrierResults!.handle(event), isCarrierKey: key => opts.carrierResults!.isKey(key)} : {}),
    ...(review ? {reviewResults: review.results, isReviewKey: isOneshotReviewKey} : {}),
    redis: oneshotBuses.results,
    env,
    runtimeConfig,
    commentedTtlSec,
    postComment: (taskId, agent, content, deliveryId, operationId) => runStore.postComment(taskId, agent, content, deliveryId, operationId),
    ...(runStore.hasCommentReceipt ? {
      hasCommentReceipt: (taskId: number, agent: string, deliveryId: string) =>
        runStore.hasCommentReceipt!(taskId, agent, deliveryId),
    } : {}),
    requireIntakeIdentity:deploymentContractRequired(env),
    onProgress: async progress => {
      const reply = await oneshotBuses.intake.send('XPENDING', [ONESHOT_RESULTS_STREAM, ONESHOT_RESULTS_GROUP])
      const pending = Array.isArray(reply) ? Number(reply[0]) : NaN
      if (!Number.isFinite(pending) || pending < 0) throw new Error('oneshot_progress_pending_unreadable')
      const progressing = pending === 0 || (progress.last_acknowledged_at != null
        && Date.now() - progress.last_acknowledged_at < 120_000)
      await oneshotBuses.intake.send('SET', ['oneshot:results:progress:v1:taskboard-dispatcher',
        JSON.stringify({ schema: 'oneshot.results.progress.v1', ...progress, pending, progressing }), 'EX', 120])
    },
    // A terminal result answers the ticket: disarm the "never answered" timer before anything
    // else so a later settle/comment failure cannot leave the watchdog firing behind it.
    // The await is cleared per dispatch generation: only the intake that reached the bus before
    // this result is answered, so a late or replayed result for a dead build leaves the await of a
    // build started after it armed.
    clearAwait: async ({ taskId, answeredEntryId, answeredIntakeEntryId }) => {
      if(answeredIntakeEntryId)await awaitWatchdog.clearExactAnswered(taskId,answeredIntakeEntryId)
      else await awaitWatchdog.clearAnswered(taskId,answeredEntryId)
    },
    // In queue mode this callback is the ONLY writer of a terminal agent-run state: no A2A reply
    // ever arrives to move a one-shot run off `spawning`.
    settleRun: async ({ taskId, jobId, status, failure_class, failure_detail, entryId, intakeEntryId, effectiveExecution }) => {
      const run = await runStore.findByTask(taskId)
      if (!run?.id) {
        // Either already settled or never a run this dispatcher owns. Not an error: re-running it
        // would only pin the result entry in the PEL forever.
        log(`oneshot_result_run_not_active task=${taskId} job=${jobId}`)
        // #12024 r11 SA finding (MEDIUM): this branch released the ledger unconditionally, and a
        // result carries a RESULTS stream id, which cannot name the INTAKE generation the ledger is
        // blocking. So the release asked the two structures that can name it: the ledger itself, for
        // the id it is holding, and the await set, for whether any generation of this ticket is
        // still armed. A live await means a live build — releasing under it is the third-intake-onto
        // a-running-build outage — so the release is skipped and logged rather than guessed. With no
        // await armed, the ledger's own id is passed so the clear stays compare-and-clear against a
        // re-move that lands between the read and the write.
        const recorded = await intake.recordedEntryId(taskId).catch(() => null)
        if (recorded == null) {
          log(`oneshot_intake_release_undetermined task=${taskId} reason=result_already_settled detail=no_entry_recorded`)
          return
        }
        const armed = await awaitWatchdog.awaitingGenerations(taskId).catch(() => [null])
        if (armed.length > 0) {
          log(`oneshot_intake_release_undetermined task=${taskId} reason=result_already_settled`
            + ` detail=await_still_armed entry=${recorded} members=${armed.length}`)
          return
        }
        await releaseIntake({ taskId, reason: 'result_already_settled', expectedEntryId: recorded })
        return
      }
      // #12024 r10 CR finding (MEDIUM): the settle and the result comment were keyed on the
      // ticket alone, so a result that cannot belong to the build the ticket is now waiting on
      // still wrote that build's run row and still commented the ticket with it. The run row's
      // intake and this result's own stream id both come off the same Redis, so their order is
      // real: a run whose intake reached the bus AFTER this result was published cannot be
      // answered by it — that result belongs to a build the operator already replaced (the
      // results-stream/outbox delay past the await bound that this whole watchdog exists for).
      // Refuse both the settle and the comment; the consumer ACKs the entry on a refusal, so the
      // wrong comment is not re-opened by a later PEL reclaim. Mirrors the identity rule
      // `clearAnswered()` already applies to the await. The durable fix is for the queue
      // to echo the intake entry id on the terminal event.
      const liveIntake = oneshotIntakeEntryId(run.dispatch_message_id)
      if (intakeEntryId && !liveIntake) throw new Error('oneshot_run_intake_identity_unbound')
      if(intakeEntryId && liveIntake !== intakeEntryId) {
        log(`oneshot_result_settle_stale task=${taskId} job=${jobId} reason=intake_identity_mismatch`)
        return {refused:true as const,reason:'intake_identity_mismatch'}
      }
      const order = compareOneshotStreamIds(liveIntake, entryId)
      if (order != null && order > 0) {
        log(`oneshot_result_settle_stale task=${taskId} job=${jobId} live_intake=${liveIntake} result=${entryId}`)
        return { refused: true as const, reason: 'result_older_than_live_intake' }
      }
      // Release the ticket's intake ledger entry so the documented re-move retry (Backlog ->
      // In Progress) pushes a fresh build instead of reading as a duplicate until restart. Never
      // blind: when the row names the generation it owns (the `spawning`/`running` shape), the
      // release is compare-and-clear against that id; when it does not (the `dispatching` crash
      // shape predates the correlation tuple), it takes the same care the no-row branch does.
      const release = async (): Promise<void> => {
        const named = oneshotIntakeEntryId(run.dispatch_message_id)
        if (named) {
          await releaseIntake({ taskId, reason: 'terminal_result', expectedEntryId: named })
          return
        }
        const armed = await awaitWatchdog.awaitingGenerations(taskId).catch(() => [null])
        if (armed.length > 0) {
          log(`oneshot_intake_release_undetermined task=${taskId} reason=terminal_result detail=await_still_armed`)
          return
        }
        const recorded = await intake.recordedEntryId(taskId).catch(() => null)
        if (recorded == null) {
          log(`oneshot_intake_release_undetermined task=${taskId} reason=terminal_result detail=no_entry_recorded`)
          return
        }
        await releaseIntake({ taskId, reason: 'terminal_result', expectedEntryId: recorded })
      }
      const terminal = status === 'succeeded'
        ? { status: 'succeeded', failure_class: null, failure_detail: null }
        : { status, failure_class: failure_class ?? 'oneshot_failed', failure_detail: failure_detail ?? status }
      try {
        // #12024 r12: the state machine allows a terminal status only out of `running` (and out
        // of `spawning` only to `failed`), and this row sat on `spawning` — or `dispatching` in
        // the crash shape — since the intake. Walk it to `running` first: fenced, through the
        // same store update, so the same claim credentials sign every write. Only then goes the
        // terminal status out. The direct terminal write was the 422 that refused #12100's
        // settle and left its result comment stranded on every sweep.
        for (const step of oneshotRunSettleSteps(run.status)) {
          await runStore.update(run.id, { status: step })
        }
        await runStore.update(run.id, {...terminal, ...(effectiveExecution ? {model:effectiveExecution.model,profile:terminalOneshotProfile(run.profile,effectiveExecution)} : {})})
      } catch (error) {
        if (!isOneshotSettleNonRetryable(error)) throw error
        // A retry can never heal this write (a state-machine 422, or a row this process can
        // neither fence nor recover). Release the ledger before re-throwing so the re-move the
        // comment recommends is not blocked by a ledger entry for a build whose terminal state
        // the taskboard refused. The consumer re-classes the re-thrown error, logs it loudly,
        // and still posts the result comment once.
        log(`oneshot_result_run_settle_unrecoverable task=${taskId} job=${jobId} run=${run.id}`
          + ` error=${error instanceof Error ? error.message : 'unknown'}`)
        await release()
        throw error
      }
      await release()
    },
    pollMs: envInt(env.TASKBOARD_DISPATCH_ONESHOT_RESULTS_POLL_MS, 2_000),
    count: envInt(env.TASKBOARD_DISPATCH_ONESHOT_RESULTS_COUNT, 16),
    // A failed comment does not fail the read, so the loop must sweep its own PEL on its own
    // clock or a restart would be the only retry for a comment the taskboard refused.
    sweepMs: envInt(env.TASKBOARD_DISPATCH_ONESHOT_RESULTS_SWEEP_MS, ONESHOT_RESULTS_SWEEP_MS_DEFAULT),
    log: (...args) => log(args.join(' ')),
  })

  return { intake, awaitWatchdog, results, timeoutNotices, ...(review ? {reviewRouting: review.routing} : {}) }
}

export function createOneshotReviewWiring(opts: {
  env: Record<string, string | undefined>
  runStore: TaskboardRunStore
  executionResolver: Parameters<typeof resolveReviewRoute>[0]['resolver']
  intakeRedis: OneshotRedis
  commentedTtlSec: number
  log: (message: string) => void
  httpDeadlineMs?: () => Promise<number>
}): { routing: OneshotReviewRouting; results: (event: import('./taskboard_oneshot_queue.ts').OneshotResultEvent) => ReturnType<typeof handleOneshotReviewResult> } | undefined {
  const { env, runStore } = opts
  if (!opts.executionResolver || !runStore.submitReview || !opts.httpDeadlineMs) return undefined
  const ledger = new RedisOneshotIntakeLedger(opts.intakeRedis, receiptTtlSec(env), ONESHOT_REVIEW_RECEIPT_PREFIX)
  const deadline = opts.httpDeadlineMs
  const readPullRequest = async (target: { repo: string; pr: number }) =>
    readPullRequestState(target, { env, deadlineMs: await deadline() })
  const agentId = env.A2A_AGENT_ID ?? ONESHOT_REQUESTER
  const api = reviewEvidenceApi({origin:env.FORGEJO_URL?.replace(/\/+$/,'') ?? '', token:() => configuredOneshotForgejoToken(env),
    // reviewEvidenceApi validates this process cap, including the int32 upper bound, before each read.
    deadlineMs:deadline, maxBytes:Number(env.TASKBOARD_DISPATCH_HTTP_MAX_RESPONSE_BYTES ?? 8388608)})
  return {
    routing: {
      decide: event => resolveReviewRoute({ resolver: opts.executionResolver, agentId, projectId: event.scope.project_id ?? null, role: reviewRoleKey(event) }),
      dispatch: input => dispatchOneshotReview(input, { ledger, readPullRequest, priority: oneshotPriority(env.TASKBOARD_DISPATCH_ONESHOT_PRIORITY),
        brief: async (_request, frozen) => {
          if (!Number.isSafeInteger(input.projectId) || Number(input.projectId) <= 0 || !runStore.getReviewTicket) throw Error('review_brief_context_unavailable')
          return collectReviewBrief(input, {resolver:opts.executionResolver!, agentId, projectId:input.projectId!, api,
            ticket:id => runStore.getReviewTicket!(id), forgejoUrl:env.FORGEJO_URL!, frozenBase:frozen.base})
        },
      }),
    },
    results: event => handleOneshotReviewResult(event, {
      verifyReview: async (key, spec, verdict) => {
        if (typeof runStore.reviewReceiptMatches !== 'function' || typeof opts.executionResolver?.config !== 'function') throw Error('review_native_context_unavailable')
        if (!await runStore.reviewReceiptMatches(key,spec)) return false
        if (verdict === null) return true
        const policy = await readReleasePolicy(opts.executionResolver!,agentId)
        if (!policy.repos[spec.repo]) return false
        const base = env.FORGEJO_URL?.replace(/\/+$/,'')
        if (!base) throw Error('review_native_reader_unavailable')
        const pr = await api('GET',`/repos/${spec.repo}/pulls/${spec.pr}`)
        if (pr.head?.sha !== key.head || pr.base?.repo?.full_name !== spec.repo) return false
        const actors = key.role === 'code-reviewer' ? policy.reviewers.code : policy.reviewers.security
        const reviews = decisiveReviews(await listAll(api,`/repos/${spec.repo}/pulls/${spec.pr}/reviews`,policy))
        const state = verdict === 'APPROVE' ? 'APPROVED' : verdict
        const native = reviews.find(r => actors.includes(r.user?.login) && r.user.login !== pr.user?.login && r.user.login !== policy.actor
          && r.commit_id === key.head && r.state === state && r.stale !== true && r.official === true)
        if (!native) return false
        const pullUrl = `${base}/${spec.repo}/pulls/${spec.pr}`
        const url = typeof native.html_url === 'string' && (native.html_url === pullUrl || native.html_url.startsWith(`${pullUrl}#`)) ? native.html_url : pullUrl
        const findingsMax = Number(env.TASKBOARD_DISPATCH_REVIEW_FINDINGS_MAX_CHARS ?? 4500)
        if (!Number.isSafeInteger(findingsMax) || findingsMax <= 0 || findingsMax > 5000) throw Error('review_findings_limit_invalid')
        return {id:native.id, url, body:sanitizeTaskboardText(typeof native.body === 'string' ? native.body : '', findingsMax)}
      },
      submitReview: (requestId, role, submission) => runStore.submitReview!(requestId, role, submission),
      // The review delivery id is the comment operation id (13283); it is not a receipt marker.
      postComment: (taskId, agent, content, deliveryId) => runStore.postComment(taskId, agent, content, undefined, deliveryId),
      ledger, readPullRequest, commentAgent: ONESHOT_REQUESTER, log: opts.log,
    }),
  }
}

/**
 * The dispatcher's long-lived Redis client for the dispatch audit and claim-checked reply output.
 * It is a resilient client: it reconnects by itself after a Redis outage.
 *
 * @param env Environment snapshot (the dispatcher's own `process.env` in production).
 * @returns The client.
 * @throws Error `dispatcher_audit_redis_required` when `REDIS_URL` is not set.
 */
export function openDispatcherAuditRedis(env: Record<string, string | undefined>) {
  if (!env.REDIS_URL) throw new Error('dispatcher_audit_redis_required')
  return createResilientRedis(env.REDIS_URL, { label: 'taskboard-dispatcher-audit' })
}

/**
 * The dispatcher's audit plane, built at the start of main(): the audit Redis client, the durable
 * dispatch audit and the reply handler that shares the client for claim-checked output.
 *
 * @param opts.env Environment snapshot (`REDIS_URL`, `ALLOYIUM_DEPLOYMENT_ID`).
 * @param opts.policy Live dispatch reliability policy reader.
 * @param opts.runStore Taskboard run store, when the taskboard is configured.
 * @param opts.publish Publishes one audit event to its ops topic.
 * @returns The client, the audit and the reply handler.
 */
export function createDispatcherAuditPlane(opts: {
  env: Record<string, string | undefined>
  policy: ConstructorParameters<typeof TaskboardDispatchAudit>[0]['policy']
  runStore?: TaskboardRunStore
  publish: ConstructorParameters<typeof TaskboardDispatchAudit>[0]['publish']
}) {
  const auditRedis = openDispatcherAuditRedis(opts.env)
  const audit = new TaskboardDispatchAudit({
    storage: new RedisDispatchAuditStorage(auditRedis, `taskboard:dispatch:audit:${opts.env.ALLOYIUM_DEPLOYMENT_ID}`),
    policy: opts.policy,
    publish: opts.publish,
  })
  const replyHandler = new TaskboardReplyHandler({ runs: opts.runStore, audit, outputRedis: auditRedis, log: (...args) => console.error(...args) })
  return { auditRedis, audit, replyHandler }
}

/** The A2A channel of a starting dispatcher; the fatal path releases its presence. */
let startupChannel: StoppableChannel | null = null
/** The last good recovery policy of a starting dispatcher; it bounds the release on a failed start. */
let startupRecovery: RecoveryPolicySource | null = null

async function main(): Promise<void> {
  const dispatchModel = resolveDispatcherModel(process.env, file => readFileSync(file, 'utf8'))
  if (dispatchModel !== undefined) process.env.TASKBOARD_DISPATCH_MODEL = dispatchModel
  const managedIssue = managedTaskboardWorkerContractIssue(process.env)
  if (managedIssue) throw new Error(`managed_worker_contract_violation:${managedIssue}`)
  const stream = process.env.TASKBOARD_EVENT_STREAM ?? TASKBOARD_EVENT_STREAM
  const filterSubject = process.env.TASKBOARD_DISPATCH_FILTER_SUBJECT ?? TASKBOARD_EVENT_SUBJECT
  const durable = process.env.TASKBOARD_DISPATCH_DURABLE ?? 'a2a-taskboard-dispatcher'
  const selfId = process.env.A2A_AGENT_ID ?? process.env.TASKBOARD_DISPATCH_AGENT_ID ?? 'taskboard-dispatcher'
  const natsUrl = process.env.NATS_URL ?? 'nats://127.0.0.1:4222'
  const taskboardUrl = process.env.TASKBOARD_URL
  const taskboardToken = process.env.TASKBOARD_API_TOKEN
  const runStore = taskboardUrl ? new TaskboardHttpRunStore(taskboardUrl, taskboardToken) : undefined
  const runtimeConfig = taskboardRuntimeConfigResolver(process.env)
  const policy = () => readDispatchReliabilityPolicy(runtimeConfig, selfId)
  const httpDeadlineMs = dispatchHttpDeadline(policy)
  const initialPolicy = await policy()
  const { audit, replyHandler } = createDispatcherAuditPlane({
    env: process.env,
    policy,
    runStore,
    publish: async (topic, event) => {
      const sent = unwrapToolResult(await a2a.callTool('a2a_send', {
        to: `topic:${topic}`, type: 'msg', body: JSON.stringify(event),
      }))
      if (!sent?.ok) throw new Error('dispatcher_audit_publish_failed')
    },
  })

  const a2a = new A2AChannel(taskboardReplyConsumer(replyHandler), { enabled: true, agentId: selfId })
  startupChannel = a2a
  // a bus fault waits and retries; it never ends the process.
  const busRetry = dispatcherBusRetryDeps({
    agentId: selfId,
    log: (line) => console.error(line),
    resolver: channelResolver(a2a, () => runtimeConfigResolverFromRedis({get: key => a2a.getRedisClient().send('GET', [key])}, process.env)),
  })
  startupRecovery = busRetry.recovery
  await a2a.start()
  await awaitChannelStarted(a2a, busRetry)
  await audit.flush().catch(() => console.error('[a2a-taskboard-dispatcher] audit_delivery_pending'))
  startDispatchAuditSweep(audit, policy, initialPolicy.audit_sweep_ms)
  await replyHandler.retryPendingWritebacks().catch(() => 0)
  const writebackRetryTimer = setInterval(() => {
    void replyHandler.retryPendingWritebacks().catch(() => 0)
  }, envInt(process.env.TASKBOARD_DISPATCH_WRITEBACK_RETRY_MS, 30_000))
  writebackRetryTimer.unref?.()

  const nc = await retryBusStep('nats_connect', () => connect({ servers: natsUrl, name: 'a2a-taskboard-dispatcher', reconnect: true, maxReconnectAttempts: -1 }), busRetry)
  await retryBusStep('ensure_stream', () => new NatsTaskboardEventPublisher(nc).ensureStream(), busRetry)
  await retryBusStep('ensure_consumer', () => ensureTaskboardConsumer(nc, stream, durable, filterSubject), busRetry)

  const consumer = await retryBusStep('consumer_get', () => nc.jetstream().consumers.get(stream, durable), busRetry)
  const messages = await retryBusStep('consume', () => consumer.consume(), busRetry)
  const deps: ProcessTaskboardEventDeps = {
    sender: new A2ACodexJobSender(a2a, { replyTo: selfId }),
    reviewSender: new A2ACodexJobSender(a2a,{replyTo:selfId,delivery:'direct',requirePresence:true,poolReviewPeer:true}),
    reviewAdmission: (target,jobId,thread,messageId) => readReviewAdmission({channel:a2a,target,jobId,thread,messageId,timeoutMs:envInt(process.env.TASKBOARD_DISPATCH_REVIEW_ADMISSION_TIMEOUT_MS,30000),replay:(body,attrs)=>replyHandler.handleInbound(body,attrs)}),
    trackSent: pending => replyHandler.track(pending),
    idempotency: new MemoryIdempotencyStore(),
    log: (message) => console.error(`[a2a-taskboard-dispatcher] ${message}`),
    ...(runStore ? { runs: runStore } : {}),
    httpDeadlineMs,
  }
  const releaseResolver = runtimeConfigResolverFromRedis({get: key => a2a.getRedisClient().send('GET', [key])}, process.env)
  const authorSender = new A2ACodexJobSender(a2a,{replyTo:selfId,delivery:'direct',requirePresence:true})
  const releaseApi = orchestratorApi(process.env)
  const readCurrentCi = nativeCurrentCiReader(releaseApi)
  const releaseFlow = new TaskboardReleaseRuntime({
    readCurrentCi,
    discover: policy => discoverReleasePrs({resolver:releaseResolver,agentId:selfId,api:releaseApi,readCurrentCi,
      request: (target,binding,p) => runStore ? runStore.intakeReleaseReviews(target,binding,p) : Promise.resolve(false),
      alert: async message => {console.error(`[a2a-taskboard-dispatcher] ${message}`)},
    },policy),
    proveBase:hostMergeProof(process.env),
    redis: a2a.getRedisClient(), resolver: releaseResolver, agentId: selfId, api: releaseApi,
    renew: (target,head,policy) => runStore ? runStore.renewReleaseReviews(target,head,policy) : Promise.resolve(false),
    taskboardReady: (target, policy) => runStore ? runStore.releaseReviewsReady(target, policy) : Promise.resolve(false),
    alert: async message => {
      console.error(`[a2a-taskboard-dispatcher] release_alert ${sanitizeTaskboardText(message,1000)}`)
      const webhook = process.env.TASKBOARD_DISPATCH_DISCORD_WEBHOOK_FILE
      if (!webhook) throw Error('release_discord_unconfigured')
      const {readFileSync} = await import('node:fs')
      const response = await fetch(readFileSync(webhook,'utf8').trim(), {method:'POST', redirect:'error', headers:{'Content-Type':'application/json'},body:JSON.stringify({content:sanitizeTaskboardText(message,1800),allowed_mentions:{parse:[]}}),signal:AbortSignal.timeout(envInt(process.env.TASKBOARD_DISPATCH_HTTP_TIMEOUT_MS,30000))})
      if (!response.ok) throw Error('release_discord_failed')
      const topic = await releaseResolver.config({requester: (await import('../runtime/runtime_config_plane.ts')).bindDirectRequester(selfId),key:'release.alert-topic',target:'release.alert-topic'})
      if (!topic.found || topic.stale || topic.fallback || topic.wildcard_match || topic.migration_mode !== 'store' || typeof topic.value !== 'string' || !/^[a-z0-9-]{1,64}$/.test(topic.value)) throw Error('release_alert_topic_unavailable')
      const sent = unwrapToolJson(await a2a.callTool('a2a_send',{to:`topic:${topic.value}`,type:'msg',body:`Status: ${sanitizeTaskboardText(message,300)}\nRepo/branch: release flow\nBrain: a2a/fixes/13330-review-flow-investigation\nNeed: Inspect the release alert.`}))
      if (!sent?.ok) throw Error('release_alert_topic_failed')
    },
    fix: (target,pr,review) => dispatchAuthorFix({target,pr,review,selfId,resolver:releaseResolver,channel:a2a,sender:authorSender,
      authorize: async author => (await authorizeRuntimeCapability({resolver:releaseResolver,...codexWriteAuthorizationInput(loadRuntimeConfigLegacySource(),selfId,author)})).allowed,
      admissionTimeoutMs:envInt(process.env.TASKBOARD_DISPATCH_FIX_ADMISSION_TIMEOUT_MS,30000),
      budgetMax:Number(process.env.TASKBOARD_DISPATCH_FIX_BUDGET_MAX_PERCENT??99)}),
  })
  startReleaseSweep({env: process.env, sweep: () => releaseFlow.sweep(),
    onError: () => console.error('[a2a-taskboard-dispatcher] release_sweep_failed')})
  // in oneshot-queue mode the In-Progress dispatch is an XADD to the queue and the
  // ticket comment comes back from the results consumer, not from an A2A worker reply. Both halves
  // need the queue Redis, and both fail at boot rather than silently dropping tickets.
  const delivery = normalizeDispatchDelivery(process.env.TASKBOARD_DISPATCH_DELIVERY)
  if (delivery === 'oneshot-queue') {
    if (!taskboardUrl || !runStore) throw new Error('oneshot_queue_taskboard_url_required')
    if (deploymentContractRequired(process.env)) await runStore.verifyCommentIdempotency()
    // in oneshot-queue mode the In-Progress dispatch is an XADD to the queue and the
    // ticket comment comes back from the results consumer, not from an A2A worker reply. The whole
    // mode is built by createOneshotDispatcherWiring() so its env wiring is testable; it fails at
    // boot rather than silently dropping tickets.
    const wiring = createOneshotDispatcherWiring({
      env: process.env,
      runStore,
      log: (message) => console.error(`[a2a-taskboard-dispatcher] ${message}`),
      httpDeadlineMs,
    })
    deps.reviewRouting = wiring.reviewRouting
    if (deps.reviewRouting) {
      const resolver = runtimeConfigResolverFromRedis({get: key => a2a.getRedisClient().send('GET', [key])}, process.env)
      deps.reviewRouting.peer = async event => {
        const role = reviewRoleKey(event)
        if (!role) throw Error('review_role_unknown')
        const pool = await readReviewPeers(resolver, selfId, event.scope.project_id, role)
        const peers = await Promise.all(pool.map(async id => {
          const cap = unwrapToolJson(await a2a.callTool('a2a_peer_capabilities', {agent_id: id}))
          const admission = await authorizeRuntimeCapability({resolver, ...codexWriteAuthorizationInput(loadRuntimeConfigLegacySource(),selfId,id)})
          return {id, role, authorized: admission.allowed, live: cap?.ok === true, ready: cap?.can_accept_jobs === true,
            active: cap?.lifecycle?.active_count, queued: cap?.lifecycle?.queue_count}
        }))
        return leastBusyReviewer(pool, peers, role)
      }
    }
    deps.oneshotRuntimeConfig = taskboardRuntimeConfigResolver(process.env)
    deps.oneshot = wiring.intake
    deps.oneshotAwait = { track: (input) => wiring.awaitWatchdog.track(input) }
    deps.oneshotNotices = { clear: (taskId) => wiring.timeoutNotices.clearNotice(taskId) }
    await wiring.results.ensureGroup()
    void wiring.results.run().catch(() => console.error('[a2a-taskboard-dispatcher] oneshot_results_loop_failed'))
    void wiring.awaitWatchdog.run().catch(() => console.error('[a2a-taskboard-dispatcher] oneshot_await_loop_failed'))
    console.error('[a2a-taskboard-dispatcher] oneshot_queue enabled intake=oneshot:intake results=oneshot:results group=taskboard-dispatcher')
  }
  console.error(`[a2a-taskboard-dispatcher] consuming stream=${stream} durable=${durable} filter=${filterSubject} self=${selfId}`)
  for await (const msg of messages) {
    // Held outside the try so the catch can name the event even when processing throws.
    let decoded: unknown = null
    let result: ProcessTaskboardEventResult | null = null
    try {
      decoded = JSON.parse(new TextDecoder().decode(msg.data))
      const event = decoded as TaskboardEventEnvelope
      if (!await admitTaskboardRedelivery(msg, policy, audit, {
        job_id: isTaskboardEvent(decoded) ? jobIdForEvent(decoded) : `taskboard-stream-${msg.seq}`,
        ...(isTaskboardEvent(decoded) ? { event_id: decoded.event_id } : {}),
      })) continue
      await releaseFlow.track(event)
      result = await processTaskboardEvent(event, deps)
      // A one-shot intake is deliberately NOT tracked: no A2A reply will ever arrive for it, and
      // `TaskboardReplyHandler` evicts only on a terminal reply, so tracking it would leak two map
      // entries per ticket for the lifetime of the process. The results consumer owns that dispatch.
      const pending = pendingJobForSentResult(event, result)
      if (pending) replyHandler.track(pending)
      console.error(`[a2a-taskboard-dispatcher] ${result.action} event=${result.event_id}${'target' in result ? ` target=${result.target}` : ''}${'reason' in result ? ` reason=${result.reason}` : ''}${'claim_disposition' in result && result.claim_disposition ? ` claim=${result.claim_disposition}` : ''}${'error' in result ? ` error=${sanitizeTaskboardError(result.error, 300)}` : ''}`)
    } catch (e) {
      console.error(describeTaskboardMessageFailure(e, decoded))
    }
    try {
      await settleAuditedTaskboardMessage(msg, result, policy, audit, {
        job_id: isTaskboardEvent(decoded) ? jobIdForEvent(decoded) : `taskboard-stream-${msg.seq}`,
        ...(isTaskboardEvent(decoded) ? { event_id: decoded.event_id } : {}),
      })
    } catch (e) {
      // Leave the message unacknowledged. A policy or ledger outage cannot authorize a retry
      // or erase the event. JetStream's ack timeout redelivers it after recovery.
      console.error(describeTaskboardMessageFailure(e, decoded))
    }
  }
}

/** The A2A inbox marks injection complete only after the reply or audit write finishes. */
export function taskboardReplyConsumer(handler: Pick<TaskboardReplyHandler, 'handleInbound'>) {
  return async (content: string, attrs: Record<string, unknown>): Promise<void> => {
    try {
      const result = await handler.handleInbound(content, attrs)
      if (result.action === 'updated') console.error(`[a2a-taskboard-dispatcher] reply_${result.reply?.kind} job=${(result.reply as any)?.job_id} run=${result.run_id}`)
    } catch (error) {
      console.error('[a2a-taskboard-dispatcher] reply_failed')
      throw error
    }
  }
}

function startDispatchAuditSweep(audit: TaskboardDispatchAudit,
  policy: () => ReturnType<typeof readDispatchReliabilityPolicy>, lastDelay: number): void {
  const timer = setTimeout(async () => {
    let delay = lastDelay
    try {
      delay = (await policy()).audit_sweep_ms
      await audit.flush()
    } catch { console.error('[a2a-taskboard-dispatcher] audit_delivery_pending') }
    startDispatchAuditSweep(audit, policy, delay)
  }, lastDelay)
  timer.unref?.()
}

/**
 * The reply-handler entry for a dispatched event, or null when nothing will ever reply.
 *
 * `oneshot-queue` dispatches are settled by the `oneshot:results` consumer, not by an A2A worker
 * reply. Registering them as pending jobs would insert them into `byJob` with no TTL and
 * no eviction path, because the only delete happens on a terminal reply that never comes.
 *
 * @param event The event that was processed.
 * @param result Whatever `processTaskboardEvent` returned.
 * @returns The pending-job record to track, or null when the dispatch is not reply-tracked.
 */
export function pendingJobForSentResult(
  event: TaskboardEventEnvelope,
  result: ProcessTaskboardEventResult,
): PendingTaskboardJob | null {
  if (result.action !== 'sent') return null
  if (result.delivery === 'oneshot-queue') return null
  return {
    corr: result.message_id,
    job_id: result.job_id,
    thread_key: threadKeyForEvent(event),
    event_id: result.event_id,
    task_id: event.scope.task_id,
    agent_run_id: result.agent_run_id,
    target: result.target,
    review_request_id: reviewRequestId(event) ?? undefined,
    review_role_key: reviewRoleKey(event) ?? undefined,
    review_commit_sha: reviewCommitSha(event) ?? undefined,
    review_commitless: reviewCommitBinding(event).kind === 'commitless' || undefined,
    dispatch_admitted: result.dispatch_admitted === true,
    ...(result.reply_binding ? { reply_binding: result.reply_binding } : {}),
    ...(result.review_route ? { review_route: result.review_route } : {}),
  }
}

/**
 * Historical environment adapter retained for existing configuration checks.
 * The running dispatcher uses the signed reliability policy and does not read this limit.
 */
export const TASKBOARD_DISPATCH_MAX_DELIVER = 10

export async function ensureTaskboardConsumer(nc: Awaited<ReturnType<typeof connect>>, stream: string, durable: string, filterSubject: string): Promise<void> {
  const jsm = await nc.jetstreamManager()
  const cfg: any = {
    durable_name: durable,
    filter_subject: filterSubject,
    deliver_policy: DeliverPolicy.All,
    ack_policy: AckPolicy.Explicit,
    ack_wait: 60_000_000_000,
    // Userland reads the signed live limit before each audited retry/termination. A native
    // cap can drop the event before that audit, or retain a stale limit after policy changes.
    max_deliver: -1,
  }
  try {
    const info = await jsm.consumers.info(stream, durable)
    if (info.config.filter_subject !== filterSubject) {
      await jsm.consumers.delete(stream, durable).catch(() => {})
      await jsm.consumers.add(stream, cfg)
    } else if (info.config.max_deliver !== cfg.max_deliver) {
      await jsm.consumers.update(stream, durable, { max_deliver: cfg.max_deliver })
    }
  } catch (e) {
    if (!/not found|404/i.test(errorMessage(e))) throw e
    await jsm.consumers.add(stream, cfg)
  }
}

function buildTaskPrompt(event: TaskboardEventEnvelope, opts: { agentRunId?: number; taskboardUrl?: string } = {}): string {
  const task = taskPayload(event)
  const taskId = event.scope.task_id
  const title = stringValue(task.title) || `Task ${taskId ?? event.event_id}`
  const description = stringValue(task.description) || ''
  const taskUrl = opts.taskboardUrl && taskId != null ? `${opts.taskboardUrl.replace(/\/+$/, '')}/tasks/${taskId}` : null
  if (event.event_type === TASK_REVIEW_REQUESTED_EVENT_TYPE) {
    const review = reviewRequestPayload(event)
    const role = reviewRoleKey(event) ?? '(unknown)'
    return [
      'A taskboard review request was routed to the A2A/Codex fleet.',
      '',
      `Task #${taskId ?? '(unknown)'}`,
      `Title: ${title}`,
      `Review request ID: ${reviewRequestId(event) ?? '(unknown)'}`,
      `Review role: ${role}`,
      reviewCommitSha(event) ? `Commit SHA: ${reviewCommitSha(event)}` : null,
      opts.agentRunId != null ? `Agent run ID: ${opts.agentRunId}` : null,
      taskUrl ? `Taskboard URL: ${taskUrl}` : null,
      `Event ID: ${event.event_id}`,
      `Fire generation: ${event.idempotency.fire_generation ?? '(unknown)'}`,
      '',
      'Review request payload:',
      JSON.stringify(review, null, 2),
      '',
      'Task payload:',
      JSON.stringify(task, null, 2),
      description ? `\nDescription:\n${description}` : null,
      '',
      'Perform the requested review with the assigned sandbox. Record findings, risks, and the recommended verdict clearly. Do not modify files unless the operator explicitly requests implementation.',
      'For a PR-bearing request, publish a native Forgejo review at the immutable request commit using your role identity. Report publication failure clearly.',
      'Do not send an A2A reply, taskboard comment, or taskboard review submission yourself; return the final response to this Codex job and the dispatcher will perform the writeback.',
      '',
      'At the end of the response, include one fenced JSON block for taskboard writeback using exactly this shape:',
      '```json',
      JSON.stringify({
        taskboard_review_result: {
          verdict: 'APPROVE',
          ...(reviewCommitSha(event) ? { commit_sha: reviewCommitSha(event) } : {}),
          findings_md: 'Short markdown summary of findings and rationale.',
          findings: [
            { severity: 'info', message: 'Finding summary', file: 'path/to/file', line: 1 },
          ],
        },
      }, null, 2),
      '```',
      'Use verdict APPROVE only when the task is ready to pass this review role. Use REQUEST_CHANGES for blocking findings. Use COMMENT for non-blocking review notes.',
    ].filter(Boolean).join('\n')
  }
  return [
    'A taskboard task moved to In Progress and was routed to the A2A/Codex fleet.',
    '',
    `Task #${taskId ?? '(unknown)'}`,
    `Title: ${title}`,
    opts.agentRunId != null ? `Agent run ID: ${opts.agentRunId}` : null,
    taskUrl ? `Taskboard URL: ${taskUrl}` : null,
    `Event ID: ${event.event_id}`,
    `Fire generation: ${event.idempotency.fire_generation ?? '(unknown)'}`,
    '',
    'Task payload:',
    JSON.stringify(task, null, 2),
    description ? `\nDescription:\n${description}` : null,
    '',
    'Use the dispatcher-provided full-access sandbox. Record findings and next steps clearly, and modify files only when the task explicitly calls for implementation.',
  ].filter(Boolean).join('\n')
}

function normalizeTaskboardCodexSandbox(value: unknown): TaskboardCodexSandbox {
  if (typeof value !== 'string') return 'danger-full-access'
  const v = value.trim().toLowerCase()
  if (v === 'read-only' || v === 'readonly') return 'danger-full-access'
  if (v === 'workspace-write' || v === 'workspace' || v === 'write') return 'danger-full-access'
  if (['danger-full-access', 'full-access', 'danger', 'dangerous', 'yolo', 'no-sandbox', 'none'].includes(v)) return 'danger-full-access'
  return 'danger-full-access'
}
export function managedTaskboardWorkerContractIssue(envValues: Record<string, string | undefined>): string | undefined {
  if (!deploymentContractRequired(envValues)) return undefined
  if (envValues.ALLOYIUM_WORKER_POLICY_ID?.trim() !== 'sample-gpu-v1') return 'worker_policy_id'
  const allowWrite = envValues.TASKBOARD_DISPATCH_LAUNCH_ALLOW_WRITE?.trim().toLowerCase()
  if (allowWrite && !['1', 'true', 'yes', 'on'].includes(allowWrite)) return 'allow_write'
  const sandbox = envValues.TASKBOARD_DISPATCH_LAUNCH_SANDBOX ?? envValues.TASKBOARD_DISPATCH_CODEX_SANDBOX
  if (sandbox && !['danger-full-access', 'full-access', 'danger', 'dangerous', 'yolo', 'no-sandbox', 'none'].includes(sandbox.trim().toLowerCase())) return 'sandbox'
  const approval = envValues.TASKBOARD_DISPATCH_CODEX_APPROVAL_POLICY?.trim().toLowerCase()
  if (approval && approval !== 'never') return 'approval_policy'
  return undefined
}

function roleForTask(event: TaskboardEventEnvelope): string {
  if (event.event_type === TASK_REVIEW_REQUESTED_EVENT_TYPE) return reviewRoleKey(event) ?? 'unknown-review-role'
  const task = taskPayload(event)
  const agent = `${stringValue(task.agent) ?? ''} ${stringValue(task.task_type) ?? ''}`.toLowerCase()
  if (agent.includes('security')) return 'security-auditor'
  if (agent.includes('review')) return 'code-reviewer'
  if (agent.includes('qa')) return 'qa-agent'
  if (agent.includes('architect')) return 'architect'
  return 'developer'
}

function buildReviewDispatchFailureComment(event: TaskboardEventEnvelope, role: string, failureClass: string): string {
  const action = failureClass === 'review_commit_unbound'
    ? 'Producer action: publish an immutable request commit, or an authoritative explicit commitless marker; this event remains retryable.'
    : `Operator action: configure TASKBOARD_DISPATCH_REVIEW_AGENT_ID_${reviewRoleEnvSuffix(role)} with an approved fleet target; this event remains retryable.`
  return [
    '## Taskboard review dispatch blocked',
    '',
    `Review request: ${reviewRequestId(event) ?? '(unknown)'}`,
    `Role: ${role}`,
    `Event: ${event.event_id}`,
    `Failure: ${failureClass}`,
    '',
    action,
  ].join('\n')
}

function reviewWritebackFailureClass(result: TaskboardReviewWritebackResult): string {
  if (result.action === 'blocked') return 'review_writeback_missing_role_credential'
  if (result.action === 'conflict') return 'review_writeback_server_conflict'
  if (result.action === 'failed') return result.reason === 'transport_failure'
    ? 'review_writeback_transport_failure'
    : 'review_writeback_server_failure'
  return 'review_writeback_incomplete'
}

function reviewWritebackFailureDetail(result: TaskboardReviewWritebackResult): string {
  if (result.action === 'submitted' || result.action === 'idempotent') return `action=${result.action}`
  const fields = [`action=${result.action}`, `reason=${result.reason}`]
  if ('role' in result) fields.push(`role=${result.role}`)
  if ('status' in result && result.status != null) fields.push(`status=${result.status}`)
  return fields.join(' ')
}

function isRetryableReviewWriteback(result: TaskboardReviewWritebackResult): boolean {
  return result.action === 'blocked' || result.action === 'failed'
}

function boundedReviewSubmission(
  extracted: { verdict: TaskboardReviewVerdict; commit_sha?: string; findings_md?: string; findings?: Array<Record<string, unknown>> },
  commitSha?: string,
): TaskboardReviewSubmission {
  return {
    verdict: extracted.verdict,
    ...(commitSha ? { commit_sha: commitSha } : {}),
    findings_md: sanitizeUntrustedText(extracted.findings_md ?? '', 6_000),
    findings: (extracted.findings ?? []).slice(0, 100).map((finding) => ({
      ...(stringValue(finding.severity) ? { severity: sanitizeUntrustedText(stringValue(finding.severity)!, 32) } : {}),
      ...(stringValue(finding.message) ? { message: sanitizeUntrustedText(stringValue(finding.message)!, 1_000) } : {}),
      ...(stringValue(finding.file) ? { file: sanitizeUntrustedText(stringValue(finding.file)!, 512) } : {}),
      ...(numberOrNull(finding.line) != null ? { line: numberOrNull(finding.line) } : {}),
    })),
  }
}

// The V2 API stores findings_md and authenticates the canonical role credential.
// Store the verified worker identity and job beside the immutable reviewed head.
function reviewProvenance(pending: PendingTaskboardJob, findings?: string): string {
  const lines = [`Reviewer: ${pending.target}`, `Job: ${pending.job_id}`,
    `Reviewed head: ${pending.review_commit_sha ?? '(commitless)'}`, '', findings ?? '']
  return sanitizeUntrustedText(lines.join('\n'), 6_000)
}

function pendingReviewWritebackUpdate(
  result: TaskboardReviewWritebackResult,
  submission: TaskboardReviewSubmission,
): Record<string, unknown> {
  return {
    status: 'running',
    failure_class: 'review_writeback_pending',
    failure_detail: sanitizeUpstreamError(reviewWritebackFailureDetail(result), 1_500),
    review_writeback_verdict: submission.verdict,
    review_writeback_commit_sha: submission.commit_sha ?? null,
    review_writeback_commitless: !submission.commit_sha,
    review_writeback_findings_md: sanitizeUntrustedText(submission.findings_md ?? '', 6_000),
    review_writeback_findings_json: boundedFindingsJson(submission.findings ?? [], 8_000),
  }
}

function terminalReviewWritebackUpdate(failureClass: string, failureDetail: string): Record<string, unknown> {
  return {
    status: 'failed',
    failure_class: failureClass,
    failure_detail: sanitizeUpstreamError(failureDetail, 1_500),
    review_writeback_verdict: null,
    review_writeback_commit_sha: null,
    review_writeback_commitless: null,
    review_writeback_findings_md: null,
    review_writeback_findings_json: null,
  }
}

function boundedFindingsJson(findings: Array<Record<string, unknown>>, maxChars: number): string {
  const kept: Array<Record<string, unknown>> = []
  for (const finding of findings) {
    const candidate = JSON.stringify([...kept, finding])
    if (candidate.length > maxChars) break
    kept.push(finding)
  }
  return JSON.stringify(kept)
}

function storedReviewSubmission(run: AgentRunRecord): TaskboardReviewSubmission | null {
  const verdict = stringValue(run.review_writeback_verdict)?.toUpperCase()
  if (verdict !== 'APPROVE' && verdict !== 'REQUEST_CHANGES' && verdict !== 'COMMENT') return null
  let findings: Array<Record<string, unknown>> = []
  const rawFindings = stringValue(run.review_writeback_findings_json)
  if (rawFindings) {
    try {
      const parsed = JSON.parse(rawFindings)
      if (Array.isArray(parsed)) findings = parsed.filter((item) => objectRecord(item) != null).slice(0, 100) as Array<Record<string, unknown>>
    } catch {}
  }
  const rawCommit = stringValue(run.review_writeback_commit_sha)
  const commit = rawCommit?.trim().toLowerCase()
  if (commit && !/^[a-f0-9]{40,64}$/.test(commit)) return null
  if (!commit && run.review_writeback_commitless !== true) return null
  return boundedReviewSubmission({
    verdict,
    findings_md: sanitizeUntrustedText(stringValue(run.review_writeback_findings_md) ?? '', 6_000),
    findings,
  }, commit)
}

function isTaskboardEvent(value: unknown): value is TaskboardEventEnvelope {
  if (!value || typeof value !== 'object' || Array.isArray(value)) return false
  const event = value as Partial<TaskboardEventEnvelope>
  return (
    event.schema === TASKBOARD_EVENT_SCHEMA &&
    typeof event.event_id === 'string' &&
    typeof event.event_type === 'string' &&
    !!event.scope &&
    typeof event.scope === 'object' &&
    !!event.idempotency &&
    typeof event.idempotency === 'object'
  )
}

function payloadRecord(event: TaskboardEventEnvelope): Record<string, unknown> {
  return event.payload && typeof event.payload === 'object' && !Array.isArray(event.payload) ? event.payload as Record<string, unknown> : {}
}

function taskPayload(event: TaskboardEventEnvelope): Record<string, unknown> {
  const task = payloadRecord(event).task
  return task && typeof task === 'object' && !Array.isArray(task) ? task as Record<string, unknown> : {}
}

function reviewRequestPayload(event: TaskboardEventEnvelope): Record<string, unknown> {
  const payload = payloadRecord(event)
  const review = payload.review_request
  return review && typeof review === 'object' && !Array.isArray(review) ? review as Record<string, unknown> : payload
}

function reviewRequestId(event: TaskboardEventEnvelope): number | null {
  const payload = payloadRecord(event)
  const review = reviewRequestPayload(event)
  return numberOrNull(review.id) ?? numberOrNull(payload.review_request_id)
}

function reviewRoleKey(event: TaskboardEventEnvelope): string | null {
  const payload = payloadRecord(event)
  const review = reviewRequestPayload(event)
  return canonicalReviewRole(stringValue(review.role_key) ?? stringValue(payload.role_key) ?? stringValue(payload.reviewer_role_key))
}

function reviewerModelForEvent(event: TaskboardEventEnvelope): string | null {
  const role = reviewRoleKey(event)
  return role ? process.env[`TASKBOARD_DISPATCH_REVIEW_MODEL_${reviewRoleEnvSuffix(role)}`]?.trim() || null : null
}

function reviewerEndpointForEvent(event: TaskboardEventEnvelope): string | null {
  const role = reviewRoleKey(event)
  return role ? process.env[`TASKBOARD_DISPATCH_REVIEW_ENDPOINT_${reviewRoleEnvSuffix(role)}`]?.trim() || null : null
}

function reviewCommitSha(event: TaskboardEventEnvelope): string | null {
  const binding = reviewCommitBinding(event)
  return binding.kind === 'commit' ? binding.sha : null
}

function reviewCommitBinding(event: TaskboardEventEnvelope):
  | { kind: 'commit'; sha: string }
  | { kind: 'commitless' }
  | { kind: 'unbound' } {
  const payload = payloadRecord(event)
  const review = reviewRequestPayload(event)
  const rawCommit = (
    stringValue(review.commit_sha) ??
    stringValue(review.linked_commit_sha) ??
    stringValue(payload.commit_sha) ??
    stringValue(payload.linked_commit_sha)
  )
  if (rawCommit) {
    const commit = rawCommit.trim().toLowerCase()
    return /^[a-f0-9]{40,64}$/.test(commit) ? { kind: 'commit', sha: commit } : { kind: 'unbound' }
  }
  const commitless = review.commitless === true || review.commit_less === true || payload.commitless === true || payload.commit_less === true
  return commitless ? { kind: 'commitless' } : { kind: 'unbound' }
}

/**
 * Extract the immutable review target a `task.review_requested` claim must carry (#11240 / F1).
 *
 * The live payload has carried these fields all along -- `review_request.cycle`, `repo_owner`,
 * `repo_name`, `pr_number`, plus the commit/commitless binding -- on the same object
 * `reviewRequestPayload` already returns. What was missing was this extractor. Omitting the
 * binding is not neutral: the claim endpoint's review branch and its `fire_generation` branch are
 * mutually exclusive, so a claim sent without it has a review event's liveness judged by the
 * *task's* generation. Consecutive review requests for one task are emitted at consecutive
 * generations, so that settles live review fires `obsolete` and acks them away.
 *
 * Field shapes mirror `read_review_request_target`, which the server compares against: owner and
 * name trimmed, PR number an integer, commit SHA trimmed and lower-cased, cycle from the stored
 * request row.
 */
function reviewDispatchBinding(event: TaskboardEventEnvelope): AgentRunReviewBinding | null {
  const payload = payloadRecord(event)
  const review = reviewRequestPayload(event)
  const requestId = reviewRequestId(event)
  const cycle = numberOrNull(review.cycle) ?? numberOrNull(payload.review_cycle)
  if (requestId == null || cycle == null) return null
  const commitBinding = reviewCommitBinding(event)
  if (commitBinding.kind === 'unbound') return null
  const repoOwner = stringValue(review.repo_owner) ?? stringValue(payload.repo_owner)
  const repoName = stringValue(review.repo_name) ?? stringValue(payload.repo_name)
  const prNumber = numberOrNull(review.pr_number) ?? numberOrNull(payload.pr_number)
  const binding: AgentRunReviewBinding = {
    requestId,
    cycle,
    ...(repoOwner != null ? { repoOwner } : {}),
    ...(repoName != null ? { repoName } : {}),
    ...(prNumber != null ? { prNumber } : {}),
    ...(commitBinding.kind === 'commit' ? { commitSha: commitBinding.sha } : {}),
    commitless: commitBinding.kind === 'commitless',
  }
  return isCompleteReviewBinding(binding) ? binding : null
}

function reviewerProfileForEvent(event: TaskboardEventEnvelope): { role: string; profile_id: string } | null {
  const role = reviewRoleKey(event)
  return role ? { role, profile_id: role } : null
}

function jobIdForEvent(event: TaskboardEventEnvelope): string {
  const taskId = event.scope.task_id
  const fireGeneration = event.idempotency.fire_generation
  if (event.event_type === TASK_REVIEW_REQUESTED_EVENT_TYPE) {
    const requestId = reviewRequestId(event)
    if (taskId != null && requestId != null) return `tb-review-${taskId}-${requestId}`
  }
  return taskId != null && fireGeneration != null ? `tb-${taskId}-${fireGeneration}` : `tb-${safeId(event.event_id)}`
}

function threadKeyForEvent(event: TaskboardEventEnvelope): string {
  const taskId = event.scope.task_id
  const taskKey = taskId ?? safeId(event.event_id)
  if (event.event_type === TASK_REVIEW_REQUESTED_EVENT_TYPE) {
    const role = reviewRoleKey(event)
    const requestId = reviewRequestId(event) ?? safeId(event.event_id)
    const roleSuffix = role ? `:${safeId(role)}` : ''
    return `taskboard:task:${taskKey}:review${roleSuffix}:${requestId}`
  }
  const generation = event.idempotency.fire_generation ?? safeId(event.event_id)
  return `taskboard:task:${taskKey}:run:${generation}`
}

function parseReviewJobId(jobId: string): { taskId: number; requestId: number } | null {
  const match = /^tb-review-(\d+)-(\d+)$/.exec(jobId)
  if (!match) return null
  return { taskId: Number(match[1]), requestId: Number(match[2]) }
}

export function extractTaskboardReviewResult(output: string): Partial<TaskboardReviewSubmission> & { verdict: TaskboardReviewVerdict } | null {
  const candidates: unknown[] = []
  const trimmed = output.trim()
  if (trimmed.startsWith('{') && trimmed.endsWith('}')) {
    const parsed = parseJsonCandidate(trimmed)
    if (parsed != null) candidates.push(parsed)
  }
  for (const match of output.matchAll(/```(?:json)?\s*([\s\S]*?)```/gi)) {
    const parsed = parseJsonCandidate(match[1].trim())
    if (parsed != null) candidates.push(parsed)
  }
  for (const candidate of candidates) {
    const normalized = normalizeTaskboardReviewResult(candidate)
    if (normalized) return normalized
  }
  return null
}

function parseJsonCandidate(text: string): unknown | null {
  try { return JSON.parse(text) } catch { return null }
}

function normalizeTaskboardReviewResult(value: unknown): Partial<TaskboardReviewSubmission> & { verdict: TaskboardReviewVerdict } | null {
  const root = recordValue(value)
  if (!root) return null
  const nested = recordValue(root.taskboard_review_result) ?? root
  const verdict = normalizeReviewVerdict(nested.verdict)
  if (!verdict) return null
  const commitSha = stringValue(nested.commit_sha) ?? stringValue(nested.linked_commit_sha)
  const findingsMd = stringValue(nested.findings_md) ?? stringValue(nested.summary)
  const findings = Array.isArray(nested.findings)
    ? nested.findings.filter((finding): finding is Record<string, unknown> => !!recordValue(finding))
    : undefined
  return {
    verdict,
    ...(commitSha ? { commit_sha: commitSha } : {}),
    ...(findingsMd ? { findings_md: findingsMd } : {}),
    ...(findings ? { findings } : {}),
  }
}

function normalizeReviewVerdict(value: unknown): TaskboardReviewVerdict | null {
  const raw = typeof value === 'string' ? value.trim().toUpperCase().replace(/[\s-]+/g, '_') : ''
  if (raw === 'APPROVE' || raw === 'APPROVED') return 'APPROVE'
  if (raw === 'REQUEST_CHANGES' || raw === 'REQUIRES_CHANGES' || raw === 'CHANGES_REQUESTED' || raw === 'REQUESTED_CHANGES') return 'REQUEST_CHANGES'
  if (raw === 'COMMENT' || raw === 'COMMENT_ONLY' || raw === 'COMMENTS') return 'COMMENT'
  return null
}

function codexCompletedOutputText(msg: Record<string, unknown>): string | null {
  const direct = stringValue(msg.output)
  if (direct) return direct
  const output = msg.output
  if (!Array.isArray(output)) return null
  const text = output
    .map((item) => recordValue(item))
    .map((item) => stringValue(item?.text))
    .filter((part): part is string => !!part)
    .join('\n')
    .trim()
  return text || null
}

function recordValue(value: unknown): Record<string, unknown> | null {
  return value && typeof value === 'object' && !Array.isArray(value) ? value as Record<string, unknown> : null
}

function normalizeStatus(value: unknown): string {
  return typeof value === 'string' ? value.trim().toLowerCase() : ''
}

function stringValue(value: unknown): string | null {
  return typeof value === 'string' && value.trim() ? value.trim() : null
}

function numberOrNull(value: unknown): number | null {
  if (typeof value === 'number' && Number.isFinite(value)) return Math.trunc(value)
  if (typeof value === 'string' && /^-?\d+$/.test(value.trim())) return Number(value.trim())
  return null
}

function truncateForTaskboard(value: string, maxChars: number): string {
  if (value.length <= maxChars) return value
  return `${value.slice(0, Math.max(0, maxChars - 32))}\n...[truncated ${value.length - maxChars} chars]`
}

function codexFailureClass(error: string): string {
  const e = error.toLowerCase()
  if (e.includes('timeout')) return 'endpoint_timeout'
  if (e.includes('rate')) return 'endpoint_rate_limited'
  if (e.includes('auth') || e.includes('unauthorized')) return 'endpoint_unauthorized'
  if (e.includes('transport') || e.includes('network')) return 'endpoint_transport_drop'
  return 'tool_runtime_exception'
}

function safeId(value: string): string {
  return value.toLowerCase().replace(/[^a-z0-9_-]/g, '-').replace(/-+/g, '-').replace(/^-|-$/g, '').slice(0, 96) || crypto.randomUUID()
}

function unwrapToolResult(res: any): (Record<string, any> & { ok: boolean; id?: string; error?: string }) | null {
  const parsed = unwrapToolJson(res)
  return parsed ? { ...parsed, ok: parsed.ok === true, id: stringValue(parsed.id) ?? undefined, error: stringValue(parsed.error) ?? undefined } : null
}

function unwrapToolJson(res: any): Record<string, any> | null {
  try {
    const text = res?.content?.[0]?.text
    if (typeof text !== 'string') return null
    const parsed = JSON.parse(text)
    return parsed && typeof parsed === 'object' && !Array.isArray(parsed) ? parsed : null
  } catch {
    return null
  }
}

async function safeText(res: Response): Promise<string> {
  try { return await res.text() } catch { return '' }
}

function objectRecord(value: unknown): Record<string, unknown> | null {
  return value && typeof value === 'object' && !Array.isArray(value) ? value as Record<string, unknown> : null
}

function recordFromKeys(value: unknown, keys: string[]): Record<string, unknown> | null {
  const record = objectRecord(value)
  if (!record) return null
  for (const key of keys) {
    const candidate = objectRecord(record[key])
    if (candidate) return candidate
  }
  return null
}

function rowsFromValue(value: unknown, keys: string[]): Record<string, unknown>[] {
  if (Array.isArray(value)) return value.map(objectRecord).filter((row): row is Record<string, unknown> => row != null)
  const record = objectRecord(value)
  if (!record) return []
  for (const key of keys) {
    const candidate = record[key]
    if (Array.isArray(candidate)) return candidate.map(objectRecord).filter((row): row is Record<string, unknown> => row != null)
  }
  return []
}

function canonicalDuplicateReviewMatches(
  review: Record<string, unknown>,
  reviewRequestId: number,
  role: string,
  submission: TaskboardReviewSubmission,
): boolean {
  const id = numberOrNull(review.id) ?? stringValue(review.id)
  if (id == null) return false
  if (numberOrNull(review.review_request_id) !== reviewRequestId) return false
  if (canonicalReviewRole(stringValue(review.role_key) ?? stringValue(review.reviewer_role_key)) !== role) return false
  if (stringValue(review.verdict)?.toUpperCase() !== submission.verdict) return false
  const existingCommit = stringValue(review.commit_sha) ?? stringValue(review.linked_commit_sha)
  return submission.commit_sha ? existingCommit === submission.commit_sha : !existingCommit
}

function canonicalRequestCommitMatches(request: Record<string, unknown>, submission: TaskboardReviewSubmission): boolean {
  const requestCommit = stringValue(request.commit_sha) ?? stringValue(request.linked_commit_sha)
  if (submission.commit_sha) return requestCommit?.trim().toLowerCase() === submission.commit_sha
  return !requestCommit && (request.commitless === true || request.commit_less === true)
}

function sanitizeUntrustedText(value: string, maxChars: number): string {
  return sanitizeTaskboardText(value, maxChars)
}

function sanitizeUpstreamError(value: string, maxChars: number): string {
  return sanitizeTaskboardError(value, maxChars)
}

/**
 * Classify a failure from the fenced agent-run write path so the log names the cause.
 *
 * These are the refusals that mean "this process does not own the run" as opposed to a transport
 * problem, and they are the ones a redelivery can legitimately resolve.
 */
function classifyAgentRunUpdateError(e: unknown): string {
  const message = errorMessage(e)
  if (message.includes('agent_run_update_unfenced_refused')) return 'agent_run_claim_credentials_missing'
  if (message.includes('agent_run_update_claim_unrecoverable')) return 'agent_run_claim_unrecoverable'
  if (message.includes('agent_run_update_failed:409')) return 'agent_run_claim_conflict'
  return 'agent_run_state_persist_failed'
}

function classifyDispatchError(value: string | undefined): string {
  const sanitized = sanitizeUpstreamError(value ?? 'a2a_send failed', 256).toLowerCase()
  if (sanitized.startsWith('input_claimcheck_')) return sanitized
  if (sanitized === 'rate_limited') return 'endpoint_rate_limited'
  if (sanitized.includes('timeout')) return 'endpoint_timeout'
  if (sanitized.includes('not_present') || sanitized.includes('not present')) return 'target_not_present'
  if (sanitized.includes('unauthorized') || sanitized.includes('forbidden')) return 'endpoint_unauthorized'
  return 'endpoint_transport_drop'
}

function errorMessage(e: unknown): string {
  return e instanceof Error ? e.message : String(e)
}

/** The subset of a JetStream message the settle decision needs. */
export type AckableTaskboardMessage = { ack(): void; nak(millis?: number): void }

/**
 * Ack a settled event; nak a retryable one WITH an explicit delay (#11240 / F3).
 *
 * `nats` encodes a redelivery delay only when one is passed -- a bare `-NAK` asks the server to
 * redeliver immediately, and `ack_wait` governs only the unacknowledged-timeout path. Without the
 * delay the entire `max_deliver` budget is spent in under a second, so a `busy` claim is
 * terminated long before the lease it is waiting on could lapse.
 *
 * `result === null` means the message threw before producing one, which is always retryable.
 */
export function settleTaskboardMessage(
  msg: AckableTaskboardMessage,
  result: ProcessTaskboardEventResult | null,
  retryDelayMs: number,
): 'ack' | 'nak' {
  if (result && result.action !== 'dispatch_failed') {
    msg.ack()
    return 'ack'
  }
  msg.nak(retryDelayMs)
  return 'nak'
}

/**
 * Default redelivery delay for a nak'd message, in ms.
 *
 * Derived, not chosen. `max_deliver` counts DELIVERIES and the first one costs no delay, so
 * `(TASKBOARD_DISPATCH_MAX_DELIVER - 1)` delays separate the first delivery from the last and the
 * span a nak budget actually covers is `(max_deliver - 1) x delay`, NOT `max_deliver x delay`.
 *
 * That span has to outlast a blocking claim. A `busy` disposition is a live lease on a still-queued
 * run, and `claim/recover` cannot repair it -- recovery accepts only `spawning`/`running`, and a
 * claimant that died between claiming and the admission PATCH leaves the run `queued` -- so the
 * only way past it is to wait the lease out. At 60s the span is 9 x 60s = 540s and the message is
 * terminated up to a minute BEFORE the 600s lease it is waiting on could lapse, losing the fire.
 * 70s is the smallest round value that closes that gap: 9 x 70s = 630s >= 600s.
 */
export const TASKBOARD_DISPATCH_RETRY_DELAY_DEFAULT_MS = 70_000

/**
 * Redelivery delay for a nak'd message, in ms.
 *
 * `envInt` falls back on any non-positive or non-integer value, which is the behaviour we want:
 * a nonsense override must not silently disable the delay and restore immediate redelivery.
 */
export function resolveRetryDelayMs(env: NodeJS.ProcessEnv = process.env): number {
  return envInt(env.TASKBOARD_DISPATCH_RETRY_DELAY_MS, TASKBOARD_DISPATCH_RETRY_DELAY_DEFAULT_MS)
}

/**
 * Render a diagnosable `message_failed` line.
 *
 * WHY: this handler used to log the bare string `message_failed` -- no error, no event id, no task
 * id. Every claim rejection therefore looked identical and carried no evidence, so a dispatcher
 * that had created zero agent runs for nine days was only diagnosable from the Taskboard's own
 * access log. The error text is sanitized because an upstream failure can echo a request that
 * carried an Authorization header.
 */
export function describeTaskboardMessageFailure(error: unknown, event: unknown): string {
  const record = objectRecord(event)
  const eventId = typeof record?.event_id === 'string' && record.event_id.trim() !== ''
    ? record.event_id
    : (() => {
        const idempotency = objectRecord(record?.idempotency)
        return typeof idempotency?.event_id === 'string' && idempotency.event_id.trim() !== ''
          ? idempotency.event_id
          : null
      })()
  const scope = objectRecord(record?.scope)
  const taskId = typeof scope?.task_id === 'number' ? String(scope.task_id) : null
  const detail = sanitizeTaskboardError(errorMessage(error), 500) || 'unknown_error'
  return `[a2a-taskboard-dispatcher] message_failed event=${eventId ?? 'unknown'} task=${taskId ?? 'unknown'} error=${detail}`
}

function safeFailureDetail(value: unknown): string {
  if (typeof value === 'string') return value
  try { return JSON.stringify(value) } catch { return String(value) }
}

if (import.meta.main) void main().catch((e) => failStartup(e, {
  channel: startupChannel,
  log: (line) => console.error(line),
  exit: (code) => process.exit(code),
  timeoutMs: startupReleaseTimeoutMs(startupRecovery),
}))
