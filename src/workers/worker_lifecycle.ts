import { createHash } from 'node:crypto'
import { DEFAULT_WORKER_RECOVERY_POLICY, workerRecoveryBackoffMs, type WorkerRecoveryPolicy } from './worker_recovery_policy.ts'

export const WORKER_LIFECYCLE_SCHEMA = 'alloyium.worker.lifecycle.v1'
export const WORKER_DRAIN_INTENT_SCHEMA = 'alloyium.worker.drain-intent.v1'

export const WORKER_LIFECYCLE_STATES = [
  'starting',
  'idle',
  'queued',
  'running',
  'draining',
  'terminal',
  'error',
] as const

export type WorkerLifecycleState = typeof WORKER_LIFECYCLE_STATES[number]
export type WorkerTerminalOutcome = 'completed' | 'failed' | 'timeout' | 'cancelled' | 'rejected' | 'restart-recovery'
export const WORKER_TERMINAL_FAULTS = ['runtime', 'environment', 'job'] as const
/**
 * Whose fault a `failed` terminal was.
 *
 * `runtime`     -- this worker is (or may be) broken. It backs off and reopens at `retry_at`
 *                  (after a runtime health probe when the runtime has one).
 * `environment` -- the job could not run for a reason OUTSIDE the worker. An exhausted account
 *                  usage limit is the motivating case: it heals when the quota window resets, so the
 *                  worker backs off and reopens when a readiness probe passes.
 * `job`         -- a provider or policy refusal of this one job, not of the worker. The worker
 *                  proved it is healthy, so it reopens at once, the same as `timeout` or `cancelled`.
 *
 * ABSENT is not a classification -- it means the terminal was written by a build that did not classify
 * (or by a classifier that could not tell), and it is treated exactly as `runtime`.
 */
export type WorkerTerminalFault = typeof WORKER_TERMINAL_FAULTS[number]
export type WorkerRecoveryRequirement = { requiresCredentialChange?: boolean }
export type WorkerReuseIntent = 'preserve' | 'reusable' | 'ephemeral'
export type WorkerRenewalRule = 'idle-after-success' | 'never'

export type WorkerCleanupMetadata = {
  policy: string
  reuse_intent: WorkerReuseIntent
  reusable: boolean
  retire_after_terminal: boolean
  renewal: WorkerRenewalRule
}

export type WorkerTerminalMetadata = {
  outcome: WorkerTerminalOutcome
  at: string
  delivered: boolean
  /** Only meaningful for `failed`. Absent = unclassified = treated as a runtime fault. */
  fault?: WorkerTerminalFault
  job_ref?: string
  recovery?: 'credential-change'
  credential_revision?: number
}

/**
 * Fleet-visible worker state. This record deliberately contains no prompt,
 * requester, cwd, thread key, raw job id, or credential-bearing values.
 */
export type WorkerLifecycleSnapshot = {
  schema: typeof WORKER_LIFECYCLE_SCHEMA
  state: WorkerLifecycleState
  state_since: string
  updated_at: string
  ready_at?: string
  queued_at?: string
  running_at?: string
  drain_requested_at?: string
  terminal_at?: string
  policy_eligible: boolean
  runtime_ready: boolean
  can_accept_jobs: boolean
  queue_count: number
  active_count: number
  max_queue: number
  max_active: number
  cleanup: WorkerCleanupMetadata
  active_job_ref?: string
  active_job_refs?: string[]
  last_terminal?: WorkerTerminalMetadata
  /** Delivered runtime failure proof survives a later concurrent success. */
  failure_terminal?: WorkerTerminalMetadata
  /**
   * The FIRST terminal whose outcome never reached its requester, kept until it is redelivered or
   * written off. `last_terminal` cannot carry this: the next completed job overwrites it, so the
   * unresolved delivery signal disappears exactly when the worker resumes doing work.
   *
   * A debt is DATA. It never closes admission: refusing work does not deliver
   * anything, and the old latch kept agent-1 out of service for days at a time.
   */
  delivery_debt?: WorkerTerminalMetadata
  /** Next background redelivery attempt. Present only while a redelivery is scheduled. */
  delivery_retry_at?: string
  /**
   * When an `error` state ends by itself. Every backoff `error` of a reusable worker carries it: a
   * worker may refuse work only while a live condition holds, and it must say when it will try again.
   */
  retry_at?: string
  reason?: string
}

export type WorkerLifecyclePublication = {
  revision: number
  snapshot: WorkerLifecycleSnapshot
}

export type WorkerLifecycleReservation = {
  revision: number
  job_ref: string
}

export type WorkerDrainIntent = {
  schema: typeof WORKER_DRAIN_INTENT_SCHEMA
  // `bounded-idle` distinguishes a bounded (non-ephemeral) worker that reached its idle bound from
  // an ephemeral worker that reached its max lifetime. The worker and the audit trail need to tell
  // the two apart. Review finding CR-9, 2026-09-13.
  reason: 'max-lifetime' | 'bounded-idle' | 'shutdown' | 'operator'
  requested_at: string
  expires_at?: string
}

type TrackerOptions = {
  policyEligible: boolean
  cleanupPolicy?: string
  reusable?: boolean
  maxActive?: number
  maxQueue?: number
  now?: () => number
  /**
   * The runtime has a health probe. A runtime failure then reopens only after the probe passes at
   * `retry_at`; without a probe it reopens at `retry_at`. Neither case latches.
   */
  runtimeHealthProbe?: boolean
  onError?: (event: { reason?: string; at: string }) => void
  /** Initial recovery tunables. The channel replaces them with the live configuration. */
  recoveryPolicy?: WorkerRecoveryPolicy
}

/** One queued or running job that is old enough to need a liveness decision. */
export type WorkerStaleJobCandidate = { jobId: string; jobRef: string; phase: WorkerJobPhase; ageMs: number }
export type WorkerJobPhase = 'queued' | 'active'

/** A job whose terminal is decided but whose runtime may still execute it (see hold()). */
export type WorkerHeldJob = { jobId: string; jobRef: string; checkAtMs: number; ageMs: number; budgetGraceUntilMs?: number }

/** One running job and how long it has run (see exceedBudget()). */
export type WorkerActiveJob = { jobId: string; jobRef: string; ageMs: number; budgetGraceUntilMs?: number }

/** Result of a readiness probe that a worker in backoff runs before it reopens. */
export type WorkerReadinessResult = { ready: boolean; retryAtMs?: number }

/**
 * Which probe ends a due backoff: `readiness` (an environmental limit, for example the Codex rate
 * windows) or `runtime-health` (the runtime's own health check after a runtime failure).
 */
export type WorkerRecoveryProbe = 'readiness' | 'runtime-health'

/**
 * Decide what to do with a job that has been queued or running for `ageMs`.
 *
 * `live` is the runtime's own answer: `true` (still executing), `false` (nothing executes it any
 * more) or `undefined` (the runtime cannot tell).
 *
 * - `true` is never resolved, at any age (PR 711 review finding 1): freeing the slot of live work
 *   admits a second job beside it and answers its requester twice.
 * - `false` is resolved once the job is old enough to be checked.
 * - `undefined` is resolved only past the ceiling: the larger of `stale_job_max_ms` and the job budget
 *   of the runtime (`budgetMs`, the longest time one job may legitimately run there).
 */
export function staleJobVerdict(ageMs: number, live: boolean | undefined, policy: WorkerRecoveryPolicy, budgetMs = 0): 'keep' | 'resolve' {
  if (live === true) return 'keep'
  if (live === false) return ageMs >= policy.staleJobProbeAfterMs ? 'resolve' : 'keep'
  return ageMs >= Math.max(policy.staleJobMaxMs, budgetMs) ? 'resolve' : 'keep'
}

const CLEANUP_POLICY_RE = /^[a-z][a-z0-9-]{0,63}$/
const PUBLIC_REASON_RE = /^[a-z0-9][a-z0-9._-]{0,127}$/
const JOB_REF_RE = /^job:[a-f0-9]{16}$/
const MAX_COUNT = 1024
const EPHEMERAL_POLICIES = new Set(['remove-after-report', 'remove-after-job', 'ephemeral', 'remove'])
const PRESERVE_POLICIES = new Set(['preserve', 'keep', 'keep-for-review', 'reusable', 'preserve-through-review', 'standing'])
const RECOVERABLE_CONTROL_REASONS = new Set([
  'drain-control-unavailable',
  'lifecycle-publish-failed',
  'restart-state-unavailable',
  'cwd-lease-lost',
  // Presence loss is a control-plane fault, not a terminal: the job (if any) is still running in this
  // process. The channel re-claims presence or asks to be restarted (a2a-channel.ts heartbeat).
  'presence-ownership-lost',
  // The own NATS connection is closed: no job can arrive. Admission closes; the process restarts
  // once no work runs (bus_self_heal.ts).
  'nats-connection-closed',
])
// A JOB outcome describes the fate of the work, not the health of the worker. A worker that ran a
// job, produced `timeout` or `cancelled`, and delivered that terminal proved every capability the
// fleet needs from it, so it reopens at once. A `failed` terminal with a `job` fault (a
// refusal of that one job) reopens at once for the same reason. Any other `failed` terminal reopens
// after a capped backoff: a `runtime` (or unclassified) fault may repeat, an `environment` fault (an
// exhausted usage limit) lasts until its window ends, which the readiness probe checks, and a
// credential fault waits for the backoff or a new signed credential revision.
const NON_FAULT_TERMINAL_OUTCOMES = new Set<WorkerTerminalOutcome>(['timeout', 'cancelled'])
const ENVIRONMENTAL_TERMINAL_FAULT: WorkerTerminalFault = 'environment'
const JOB_TERMINAL_FAULT: WorkerTerminalFault = 'job'
// Upper bound for the consecutive-failure counter. Invariant: the backoff exponent is already clamped
// at 30 in workerRecoveryBackoffMs, so a larger streak changes nothing; this only keeps the counter finite.
const MAX_FAILURE_STREAK = 64

const isObject = (value: unknown): value is Record<string, unknown> =>
  typeof value === 'object' && value !== null && !Array.isArray(value)

function iso(value: number): string {
  return new Date(value).toISOString()
}

function cleanTimestamp(value: unknown): string | undefined {
  if (typeof value !== 'string' || value.length < 20 || value.length > 40) return undefined
  return Number.isFinite(Date.parse(value)) ? new Date(Date.parse(value)).toISOString() : undefined
}

function cleanCount(value: unknown, min = 0): number | undefined {
  return typeof value === 'number' && Number.isInteger(value) && value >= min && value <= MAX_COUNT ? value : undefined
}

/** Validate a queue limit against the existing lifecycle wire format. */
export function validWorkerQueueLimit(value: number): boolean {
  return cleanCount(value, 1) !== undefined
}

function cleanReason(value: unknown): string | undefined {
  if (typeof value !== 'string') return undefined
  const normalized = value.trim().toLowerCase()
  return PUBLIC_REASON_RE.test(normalized) ? normalized : undefined
}

export function publicWorkerJobRef(jobId: unknown): string | undefined {
  if (typeof jobId !== 'string') return undefined
  const bounded = jobId.trim()
  if (!bounded || bounded.length > 512 || /[\u0000-\u001f\u007f]/.test(bounded)) return undefined
  return `job:${createHash('sha256').update(bounded).digest('hex').slice(0, 16)}`
}

export function workerCleanupMetadata(cleanupPolicy: unknown, reusableOverride?: boolean): WorkerCleanupMetadata {
  const raw = typeof cleanupPolicy === 'string' ? cleanupPolicy.trim().toLowerCase() : ''
  const policy = CLEANUP_POLICY_RE.test(raw) ? raw : 'preserve'
  const ephemeral = EPHEMERAL_POLICIES.has(policy)
  const reusable = reusableOverride === undefined ? !ephemeral : reusableOverride && !ephemeral
  const reuseIntent: WorkerReuseIntent = ephemeral
    ? 'ephemeral'
    : policy === 'preserve' || PRESERVE_POLICIES.has(policy)
      ? 'preserve'
      : reusable ? 'reusable' : 'preserve'
  return {
    policy,
    reuse_intent: reuseIntent,
    reusable,
    retire_after_terminal: ephemeral,
    renewal: reusable ? 'idle-after-success' : 'never',
  }
}

function sanitizeCleanup(value: unknown): WorkerCleanupMetadata | null {
  if (!isObject(value) || typeof value.policy !== 'string' || !CLEANUP_POLICY_RE.test(value.policy)) return null
  if (value.reuse_intent !== 'preserve' && value.reuse_intent !== 'reusable' && value.reuse_intent !== 'ephemeral') return null
  if (typeof value.reusable !== 'boolean' || typeof value.retire_after_terminal !== 'boolean') return null
  if (value.renewal !== 'idle-after-success' && value.renewal !== 'never') return null
  const policyIsEphemeral = EPHEMERAL_POLICIES.has(value.policy)
  if (policyIsEphemeral !== (value.reuse_intent === 'ephemeral')) return null
  if ((value.reuse_intent === 'ephemeral') !== value.retire_after_terminal) return null
  if (value.reuse_intent === 'reusable' && !value.reusable) return null
  if (value.retire_after_terminal && value.reusable) return null
  if ((value.renewal === 'idle-after-success') !== value.reusable) return null
  return {
    policy: value.policy,
    reuse_intent: value.reuse_intent,
    reusable: value.reusable,
    retire_after_terminal: value.retire_after_terminal,
    renewal: value.renewal,
  }
}

function sanitizeTerminal(value: unknown): WorkerTerminalMetadata | null {
  if (!isObject(value)) return null
  if (!['completed', 'failed', 'timeout', 'cancelled', 'rejected', 'restart-recovery'].includes(String(value.outcome))) return null
  const at = cleanTimestamp(value.at)
  if (!at || typeof value.delivered !== 'boolean') return null
  const jobRef = value.job_ref === undefined ? undefined : (typeof value.job_ref === 'string' && JOB_REF_RE.test(value.job_ref) ? value.job_ref : null)
  if (jobRef === null) return null
  // An UNRECOGNISED fault is DROPPED, not rejected -- the one place this sanitizer is deliberately
  // lenient. Rejecting would return null for the whole snapshot, which recover() turns into
  // `error/restart-state-invalid`: a build that met a fault value added by a NEWER build would wedge
  // itself, converting a forward-compatibility gap into the exact outage this field exists to stop.
  // Dropping is safe because it can only ever REMOVE capacity: an unclassified terminal is treated
  // as a runtime fault and keeps failing closed.
  const fault = (WORKER_TERMINAL_FAULTS as readonly unknown[]).includes(value.fault)
    ? value.fault as WorkerTerminalFault
    : undefined
  const recovery = value.recovery
  if (recovery !== undefined && (recovery !== 'credential-change' || value.outcome !== 'failed' ||
      !Number.isSafeInteger(value.credential_revision) || Number(value.credential_revision) < 0)) return null
  if (recovery === undefined && value.credential_revision !== undefined) return null
  return {
    outcome: value.outcome as WorkerTerminalOutcome,
    at,
    delivered: value.delivered,
    ...(fault ? { fault } : {}),
    ...(jobRef ? { job_ref: jobRef } : {}),
    ...(recovery ? { recovery, credential_revision: Number(value.credential_revision) } : {}),
  }
}

/** Strict sanitizer: inconsistent counts/state are invalid, never normalized into capacity. */
export function sanitizeWorkerLifecycle(value: unknown): WorkerLifecycleSnapshot | null {
  if (!isObject(value) || value.schema !== WORKER_LIFECYCLE_SCHEMA) return null
  if (!(WORKER_LIFECYCLE_STATES as readonly unknown[]).includes(value.state)) return null
  const state = value.state as WorkerLifecycleState
  const stateSince = cleanTimestamp(value.state_since)
  const updatedAt = cleanTimestamp(value.updated_at)
  const queueCount = cleanCount(value.queue_count)
  const activeCount = cleanCount(value.active_count)
  const maxQueue = cleanCount(value.max_queue)
  const maxActive = cleanCount(value.max_active, 1)
  const cleanup = sanitizeCleanup(value.cleanup)
  if (!stateSince || !updatedAt || queueCount === undefined || activeCount === undefined || maxQueue === undefined || maxActive === undefined || !cleanup) return null
  if (queueCount > maxQueue || activeCount > maxActive) return null
  if (state === 'idle' && (queueCount !== 0 || activeCount !== 0)) return null
  if (state === 'queued' && queueCount === 0) return null
  if (state === 'running' && activeCount === 0) return null
  if ((state === 'terminal' || state === 'error') && (queueCount !== 0 || activeCount !== 0)) return null
  if (typeof value.policy_eligible !== 'boolean' || typeof value.runtime_ready !== 'boolean') return null
  const activeJobRef = value.active_job_ref === undefined
    ? undefined
    : typeof value.active_job_ref === 'string' && JOB_REF_RE.test(value.active_job_ref) ? value.active_job_ref : null
  if (activeJobRef === null) return null
  const activeJobRefs = value.active_job_refs
  if (activeJobRefs !== undefined && (!Array.isArray(activeJobRefs) ||
      activeJobRefs.length !== activeCount || new Set(activeJobRefs).size !== activeJobRefs.length ||
      activeJobRefs.some(ref => typeof ref !== 'string' || !JOB_REF_RE.test(ref)) ||
      (activeCount > 0 && activeJobRefs[0] !== activeJobRef))) return null
  if ((queueCount > 0 || activeCount > 0) && !activeJobRef) return null
  if (queueCount === 0 && activeCount === 0 && activeJobRef) return null
  const lastTerminal = value.last_terminal === undefined ? undefined : sanitizeTerminal(value.last_terminal)
  if (value.last_terminal !== undefined && !lastTerminal) return null
  const failureTerminal = value.failure_terminal === undefined ? undefined : sanitizeTerminal(value.failure_terminal)
  if (value.failure_terminal !== undefined && (!failureTerminal || failureTerminal.outcome !== 'failed' ||
      failureTerminal.delivered !== true || failureTerminal.fault === 'environment' || failureTerminal.fault === 'job')) return null
  const deliveryDebt = value.delivery_debt === undefined ? undefined : sanitizeTerminal(value.delivery_debt)
  if (value.delivery_debt !== undefined && !deliveryDebt) return null
  // A debt is by definition an UNDELIVERED terminal. `delivered: true` is self-contradictory: it
  // would assert an outstanding obligation and its own settlement in the same record. Accepting it
  // would let a malformed or forged record park a permanent debt that reconciliation never clears,
  // or -- worse -- read as evidence that a debt was settled when nothing delivered it. Reject the
  // whole snapshot rather than silently repair one field.
  if (deliveryDebt && deliveryDebt.delivered !== false) return null
  const readyAt = value.ready_at === undefined ? undefined : cleanTimestamp(value.ready_at)
  const queuedAt = value.queued_at === undefined ? undefined : cleanTimestamp(value.queued_at)
  const runningAt = value.running_at === undefined ? undefined : cleanTimestamp(value.running_at)
  const drainRequestedAt = value.drain_requested_at === undefined ? undefined : cleanTimestamp(value.drain_requested_at)
  const terminalAt = value.terminal_at === undefined ? undefined : cleanTimestamp(value.terminal_at)
  if ((value.ready_at !== undefined && !readyAt) || (value.queued_at !== undefined && !queuedAt) ||
      (value.running_at !== undefined && !runningAt) || (value.drain_requested_at !== undefined && !drainRequestedAt) ||
      (value.terminal_at !== undefined && !terminalAt)) return null
  if (state === 'draining' && !drainRequestedAt) return null
  if (state === 'terminal' && (!terminalAt || !lastTerminal)) return null
  const reason = value.reason === undefined ? undefined : cleanReason(value.reason)
  if (value.reason !== undefined && !reason) return null
  const retryAt = value.retry_at === undefined ? undefined : cleanTimestamp(value.retry_at)
  const deliveryRetryAt = value.delivery_retry_at === undefined ? undefined : cleanTimestamp(value.delivery_retry_at)
  if ((value.retry_at !== undefined && !retryAt) || (value.delivery_retry_at !== undefined && !deliveryRetryAt)) return null
  const derivedCapacity = value.policy_eligible && value.runtime_ready && ['idle', 'queued', 'running'].includes(state) && !drainRequestedAt && queueCount < maxQueue && activeCount + queueCount < maxActive
  return {
    schema: WORKER_LIFECYCLE_SCHEMA,
    state,
    state_since: stateSince,
    updated_at: updatedAt,
    ...(readyAt ? { ready_at: readyAt } : {}),
    ...(queuedAt ? { queued_at: queuedAt } : {}),
    ...(runningAt ? { running_at: runningAt } : {}),
    ...(drainRequestedAt ? { drain_requested_at: drainRequestedAt } : {}),
    ...(terminalAt ? { terminal_at: terminalAt } : {}),
    policy_eligible: value.policy_eligible,
    runtime_ready: value.runtime_ready,
    can_accept_jobs: value.can_accept_jobs === true && derivedCapacity,
    queue_count: queueCount,
    active_count: activeCount,
    max_queue: maxQueue,
    max_active: maxActive,
    cleanup,
    ...(activeJobRef ? { active_job_ref: activeJobRef } : {}),
    ...(activeJobRefs === undefined ? {} : { active_job_refs: [...activeJobRefs] }),
    ...(lastTerminal ? { last_terminal: lastTerminal } : {}),
    ...(failureTerminal ? { failure_terminal: failureTerminal } : {}),
    ...(deliveryDebt ? { delivery_debt: deliveryDebt } : {}),
    ...(deliveryRetryAt ? { delivery_retry_at: deliveryRetryAt } : {}),
    ...(retryAt ? { retry_at: retryAt } : {}),
    ...(reason ? { reason } : {}),
  }
}

export function sanitizeWorkerDrainIntent(value: unknown): WorkerDrainIntent | null {
  if (!isObject(value) || value.schema !== WORKER_DRAIN_INTENT_SCHEMA) return null
  if (value.reason !== 'max-lifetime' && value.reason !== 'bounded-idle' && value.reason !== 'shutdown' && value.reason !== 'operator') return null
  const requestedAt = cleanTimestamp(value.requested_at)
  const expiresAt = value.expires_at === undefined ? undefined : cleanTimestamp(value.expires_at)
  if (!requestedAt || (value.expires_at !== undefined && !expiresAt)) return null
  return {
    schema: WORKER_DRAIN_INTENT_SCHEMA,
    reason: value.reason,
    requested_at: requestedAt,
    ...(expiresAt ? { expires_at: expiresAt } : {}),
  }
}

export function buildWorkerDrainIntent(reason: WorkerDrainIntent['reason'], now = Date.now(), expiresAt?: number): WorkerDrainIntent {
  return {
    schema: WORKER_DRAIN_INTENT_SCHEMA,
    reason,
    requested_at: iso(now),
    ...(expiresAt === undefined ? {} : { expires_at: iso(expiresAt) }),
  }
}

export const WORKER_LIFECYCLE_EVENT_SCHEMA = 'alloyium.worker.lifecycle-event.v1'
/** Lifecycle points that only the launcher observes: container start, drain intent, reap. */
export const LAUNCHER_LIFECYCLE_STATES = ['launched', 'draining', 'reaped'] as const
export type LauncherLifecycleState = typeof LAUNCHER_LIFECYCLE_STATES[number]
// RFC 1035 caps a host name at 253 characters. The cap keeps an event bounded; it is not a tunable.
const HOST_NAME_MAX = 253

/**
 * One lifecycle transition on the bus (13455). The event is a snapshot, keyed by
 * (agent_id, updated_at, revision). Redis stays the durable truth; a lost event costs one retry.
 * It carries no prompt, requester, job id, cwd, or credential.
 */
export type WorkerLifecycleEvent = {
  schema: typeof WORKER_LIFECYCLE_EVENT_SCHEMA
  agent_id: string
  host: string
  source: 'worker' | 'launcher'
  state: WorkerLifecycleState | LauncherLifecycleState
  prev_state: WorkerLifecycleState | LauncherLifecycleState | null
  reason: string | null
  /** The worker tracker revision. Launcher events carry 0: a launcher has no tracker. */
  revision: number
  can_accept_jobs: boolean
  active_count: number
  queue_count: number
  updated_at: string
}

/**
 * Build the worker event for a lifecycle write that Redis accepted.
 *
 * @param input.publication The exact transition the Lua script wrote.
 * @param input.prevState The state of the previous accepted write, or null at the first one.
 * @returns The bus event for that transition.
 */
export function workerLifecycleEvent(input: {
  agentId: string
  host: string
  publication: WorkerLifecyclePublication
  prevState: WorkerLifecycleEvent['prev_state']
}): WorkerLifecycleEvent {
  const s = input.publication.snapshot
  return {
    schema: WORKER_LIFECYCLE_EVENT_SCHEMA, agent_id: input.agentId, host: String(input.host).slice(0, HOST_NAME_MAX),
    source: 'worker', state: s.state, prev_state: input.prevState, reason: s.reason ?? null,
    revision: input.publication.revision, can_accept_jobs: s.can_accept_jobs,
    active_count: s.active_count, queue_count: s.queue_count, updated_at: s.updated_at,
  }
}

/**
 * Build a launcher event. A launched or reaped container holds no work, so the counts are 0
 * unless the caller read them from the worker lifecycle record.
 *
 * @returns The bus event, or null when the reason is not a public reason token.
 */
export function launcherLifecycleEvent(input: {
  agentId: string
  host: string
  state: LauncherLifecycleState
  reason: string
  now?: number
  counts?: { active_count?: number; queue_count?: number }
}): WorkerLifecycleEvent | null {
  const reason = cleanReason(input.reason)
  if (!reason) return null
  return {
    schema: WORKER_LIFECYCLE_EVENT_SCHEMA, agent_id: input.agentId, host: String(input.host).slice(0, HOST_NAME_MAX),
    source: 'launcher', state: input.state, prev_state: null, reason, revision: 0, can_accept_jobs: false,
    active_count: cleanCount(input.counts?.active_count) ?? 0, queue_count: cleanCount(input.counts?.queue_count) ?? 0,
    updated_at: iso(input.now ?? Date.now()),
  }
}

export function workerTerminalOutcomeForStatus(status: unknown, timedOut = false): Exclude<WorkerTerminalOutcome, 'rejected' | 'restart-recovery'> {
  const normalized = String(status ?? '').trim().toLowerCase()
  if (timedOut || normalized === 'timeout' || normalized === 'timed_out') return 'timeout'
  if (normalized === 'completed' || normalized === 'success') return 'completed'
  if (normalized === 'interrupted' || normalized === 'cancelled' || normalized === 'canceled') return 'cancelled'
  return 'failed'
}

export class WorkerLifecycleTracker {
  private readonly now: () => number
  private readonly cleanup: WorkerCleanupMetadata
  private maxActive: number
  private maxQueue: number
  private pendingMaxActive?: number
  private pendingMaxQueue?: number
  private readonly policyEligible: boolean
  private policy: WorkerRecoveryPolicy
  private state: WorkerLifecycleState = 'starting'
  private stateSince: string
  private updatedAt: string
  private runtimeReady = false
  private readyAt?: string
  private queuedAt?: string
  private runningAt?: string
  private drainRequestedAt?: string
  private terminalAt?: string
  private reason?: string
  private lastTerminal?: WorkerTerminalMetadata
  private failureTerminal?: WorkerTerminalMetadata
  private credentialRevision = 0
  private deliveryDebt?: WorkerTerminalMetadata
  private deliveryRetryAt?: string
  /** Epoch ms at which an `error` backoff ends; undefined when no automatic retry is pending. */
  private retryAtMs?: number
  /** The probe that must pass before a due backoff reopens; undefined reopens at once. */
  private retryProbe?: WorkerRecoveryProbe
  /** Epoch ms of the first failed runtime health check of the current backoff. */
  private runtimeHealthFailingSinceMs?: number
  /** Consecutive failures without a success; drives the doubling backoff. */
  private failureStreak = 0
  private readonly runtimeHealthProbe: boolean
  private readonly onError?: TrackerOptions['onError']
  private queued = new Map<string, string>()
  private active = new Map<string, string>()
  private requestDeliveries = new Map<string, string>()
  /** Epoch ms at which each queued or running job entered its current phase. */
  private phaseSince = new Map<string, number>()
  /** Jobs whose terminal is decided but whose runtime may still execute them: jobId -> hold state. */
  private held = new Map<string, { checkAtMs: number; attempts: number; budgetGraceUntilMs?: number }>()
  private revision = 0
  private queuedRevisions = new Map<string, number>()

  constructor(options: TrackerOptions) {
    this.runtimeHealthProbe = options.runtimeHealthProbe === true
    this.onError = options.onError
    this.now = options.now ?? Date.now
    this.cleanup = workerCleanupMetadata(options.cleanupPolicy, options.reusable)
    this.maxActive = Math.max(1, Math.min(MAX_COUNT, Math.trunc(options.maxActive ?? 1) || 1))
    this.maxQueue = Math.max(1, Math.min(MAX_COUNT, Math.trunc(options.maxQueue ?? 1) || 1))
    this.policyEligible = options.policyEligible
    this.policy = options.recoveryPolicy ?? DEFAULT_WORKER_RECOVERY_POLICY
    this.stateSince = this.updatedAt = iso(this.now())
  }

  /** Apply a live queue limit without dropping reservations already owed work. */
  setMaxQueue(value: number): boolean {
    const validated = cleanCount(value, 1)
    if (validated === undefined) throw new Error('worker_lifecycle_queue_limit_invalid')
    this.pendingMaxQueue = validated
    if (this.queued.size > validated) { this.touch(undefined, this.reason); return false }
    this.pendingMaxQueue = undefined
    if (this.maxQueue !== validated) { this.maxQueue = validated; this.revision++ }
    return true
  }

  /** Defer a reduction until tracked work fits. Accepted work keeps its reservation. */
  setMaxActive(value: number): boolean {
    const validated = cleanCount(value, 1)
    if (validated === undefined) throw new Error('worker_lifecycle_active_limit_invalid')
    this.pendingMaxActive = validated
    if (this.active.size + this.queued.size + this.requestDeliveries.size > validated) { this.touch(undefined, this.reason); return false }
    this.pendingMaxActive = undefined
    if (this.maxActive !== validated) { this.maxActive = validated; this.revision++ }
    return true
  }

  /**
   * This signal comes only from the enrolled signed configuration reader. A revision newer than the
   * one a credential failure recorded makes that backoff due at once: the credential was repaired.
   */
  observeCredentialRevision(value: number): void {
    if (!Number.isSafeInteger(value) || value < 0) throw new Error('worker_credential_revision_invalid')
    if (value <= this.credentialRevision) return
    this.credentialRevision = value
    const proof = this.failureTerminal ?? this.lastTerminal
    if (this.state === 'error' && this.retryAtMs !== undefined && proof?.recovery === 'credential-change' &&
        value > proof.credential_revision!) {
      this.retryAtMs = this.now()
      this.retryProbe = undefined
    }
    this.touch(undefined, this.reason)
  }

  /** The state the tracked work implies, ignoring a backoff or a retirement. */
  private workloadState(): WorkerLifecycleState {
    if (this.drainRequestedAt) return 'draining'
    return this.active.size ? 'running' : this.queued.size ? 'queued' : 'idle'
  }

  private workState(): WorkerLifecycleState {
    if (this.state === 'error' || this.state === 'terminal') return this.state
    return this.workloadState()
  }

  private touch(next?: WorkerLifecycleState, reason?: string): void {
    if (this.pendingMaxActive !== undefined && this.active.size + this.queued.size + this.requestDeliveries.size <= this.pendingMaxActive) {
      this.maxActive = this.pendingMaxActive; this.pendingMaxActive = undefined
    }
    if (this.pendingMaxQueue !== undefined && this.queued.size <= this.pendingMaxQueue) {
      this.maxQueue = this.pendingMaxQueue; this.pendingMaxQueue = undefined
    }
    const enteredError = next === 'error' && this.state !== 'error'
    const at = iso(this.now())
    if (next && next !== this.state) {
      this.state = next
      this.stateSince = at
    }
    // Leaving `error` ends any scheduled retry; a stale retry_at must never outlive its state.
    // (A held job publishes its own next check: see snapshot().)
    if (this.state !== 'error') {
      this.retryAtMs = undefined
      this.retryProbe = undefined
      this.runtimeHealthFailingSinceMs = undefined
    }
    this.updatedAt = at
    this.reason = reason ? cleanReason(reason) : undefined
    this.revision++
    if (enteredError) this.onError?.({ reason: this.reason, at })
  }

  private jobRef(jobId: string): string {
    return publicWorkerJobRef(jobId) ?? `job:${createHash('sha256').update(String(jobId)).digest('hex').slice(0, 16)}`
  }

  private hasWork(): boolean {
    return this.queued.size > 0 || this.active.size > 0
  }

  private forget(jobId: string): void {
    this.queued.delete(jobId)
    this.queuedRevisions.delete(jobId)
    this.active.delete(jobId)
    this.phaseSince.delete(jobId)
    this.held.delete(jobId)
  }

  /** The state a worker takes when a tracked job leaves without a new terminal decision. */
  private settleAfterJob(reason: string): void {
    if (this.hasWork()) this.touch(undefined, this.reason)
    else if (this.drainRequestedAt || this.cleanup.retire_after_terminal || !this.cleanup.reusable) this.touch('terminal', reason)
    // A backoff in force keeps its retry_at (a concurrent job ended during it).
    else if (this.state === 'error') this.touch(undefined, this.reason)
    else this.touch('idle', reason)
  }

  private nextHeldCheckMs(): number | undefined {
    let next: number | undefined
    for (const hold of this.held.values()) {
      const at = hold.budgetGraceUntilMs === undefined ? hold.checkAtMs : Math.min(hold.checkAtMs, hold.budgetGraceUntilMs)
      if (next === undefined || at < next) next = at
    }
    return next
  }

  /**
   * Enter a bounded `error` backoff. The worker reopens by itself at `retry_at` (after `probe` passes
   * when one is named). A non-reusable worker retires instead: it exists for one job.
   */
  private enterBackoff(reason: string, probe?: WorkerRecoveryProbe): void {
    if (!this.cleanup.reusable) {
      this.touch('error', reason)
      return
    }
    this.failureStreak = Math.min(this.failureStreak + 1, MAX_FAILURE_STREAK)
    const delay = workerRecoveryBackoffMs(this.failureStreak, this.policy.errorBackoffBaseMs, this.policy.errorBackoffMaxMs)
    this.touch('error', reason)
    this.retryAtMs = this.now() + delay
    this.retryProbe = probe
  }

  /** The probe a runtime failure waits for: the runtime health check when the runtime has one. */
  private runtimeFailureProbe(): WorkerRecoveryProbe | undefined {
    return this.runtimeHealthProbe ? 'runtime-health' : undefined
  }

  /** Replace the recovery tunables with the live configuration. Takes effect at the next decision. */
  setRecoveryPolicy(policy: WorkerRecoveryPolicy): void {
    this.policy = policy
  }

  snapshot(): WorkerLifecycleSnapshot {
    // Pending rejected replies retain a delivery lane, including Cortex's serial lane.
    const activeCount = Math.max(this.active.size, Math.min(this.maxActive, this.requestDeliveries.size))
    const activeJobRefs = [...new Set([...this.active.values(), ...this.requestDeliveries.values()])].slice(0, activeCount)
    const activeJobRef = activeJobRefs[0] ?? this.queued.values().next().value
    const state = this.drainRequestedAt && this.state !== 'error' && this.state !== 'terminal' ? 'draining'
      : activeCount > 0 ? 'running' : this.queued.size > 0 ? 'queued' : this.state
    const canAcceptJobs = this.policyEligible && this.runtimeReady && !this.drainRequestedAt &&
      ['idle', 'queued', 'running'].includes(this.state) && this.queued.size < (this.pendingMaxQueue ?? this.maxQueue) &&
      this.active.size + this.queued.size + this.requestDeliveries.size < (this.pendingMaxActive ?? this.maxActive)
    return {
      schema: WORKER_LIFECYCLE_SCHEMA,
      state,
      state_since: state === this.state ? this.stateSince : this.updatedAt,
      updated_at: this.updatedAt,
      ...(this.readyAt ? { ready_at: this.readyAt } : {}),
      ...(this.queuedAt ? { queued_at: this.queuedAt } : {}),
      ...(this.runningAt ? { running_at: this.runningAt } : {}),
      ...(this.drainRequestedAt ? { drain_requested_at: this.drainRequestedAt } : {}),
      ...(this.terminalAt ? { terminal_at: this.terminalAt } : {}),
      policy_eligible: this.policyEligible,
      runtime_ready: this.runtimeReady,
      can_accept_jobs: canAcceptJobs,
      queue_count: this.queued.size,
      active_count: activeCount,
      max_queue: this.maxQueue,
      max_active: this.maxActive,
      cleanup: this.cleanup,
      ...(activeJobRef ? { active_job_ref: activeJobRef } : {}),
      active_job_refs: activeJobRefs,
      ...(this.lastTerminal ? { last_terminal: this.lastTerminal } : {}),
      ...(this.failureTerminal ? { failure_terminal: this.failureTerminal } : {}),
      ...(this.deliveryDebt ? { delivery_debt: this.deliveryDebt } : {}),
      ...(this.deliveryRetryAt ? { delivery_retry_at: this.deliveryRetryAt } : {}),
      ...(this.state === 'error' && this.retryAtMs !== undefined
        ? { retry_at: iso(this.retryAtMs) }
        : this.held.size > 0 ? { retry_at: iso(this.nextHeldCheckMs()!) } : {}),
      ...(this.reason ? { reason: this.reason } : {}),
    }
  }

  /** Capture the exact in-memory transition a serialized Redis write represents. */
  publication(): WorkerLifecyclePublication {
    return { revision: this.revision, snapshot: this.snapshot() }
  }

  /** Capture and later revalidate the exact queued reservation being admitted. */
  queuedReservation(jobId: string): WorkerLifecycleReservation | undefined {
    const jobRef = this.queued.get(jobId)
    return jobRef ? { revision: this.queuedRevisions.get(jobId)!, job_ref: jobRef } : undefined
  }

  isActive(jobId: string): boolean { return this.active.has(jobId) }

  matchesQueuedReservation(jobId: string, reservation: WorkerLifecycleReservation): boolean {
    return this.runtimeReady && !this.drainRequestedAt && this.state !== 'error' &&
      this.queuedRevisions.get(jobId) === reservation.revision && this.queued.get(jobId) === reservation.job_ref
  }

  /** The public reference this tracker uses for a raw job id. */
  publicJobRef(jobId: string): string {
    return this.active.get(jobId) ?? this.queued.get(jobId) ?? this.requestDeliveries.get(jobId) ?? this.jobRef(jobId)
  }

  /**
   * Adopt the record a previous process left behind. Nothing in it can keep a REUSABLE worker
   * closed: lost work becomes a recorded `restart-recovery` terminal plus a debt,
   * an error of any reason (including an unreadable record and a credential failure) restarts
   * clean, and the channel tells each requester of lost work. Only two states survive a restart by
   * design: a non-shutdown drain (an operator or launcher decision with its own release tool) and a
   * non-reusable worker that already ended its one job.
   */
  recover(value: unknown): 'missing' | 'invalid' | 'clean' | 'active-interrupted' | 'shutdown-recovery' | 'draining' | 'terminal' | 'recoverable-error' | 'error' {
    if (value == null) {
      this.lastTerminal = undefined
      this.failureTerminal = undefined
      this.terminalAt = undefined
      this.runtimeReady = false
      this.touch('starting', 'restart-missing')
      return 'missing'
    }
    const previous = sanitizeWorkerLifecycle(value)
    if (!previous) {
      // An unreadable record proves nothing, so it cannot justify refusing work. Start clean and
      // say so; the channel logs the reset. (It used to latch as `restart-state-invalid`.)
      this.lastTerminal = undefined
      this.failureTerminal = undefined
      this.terminalAt = undefined
      this.runtimeReady = false
      this.touch('starting', 'restart-state-invalid-reset')
      return 'invalid'
    }
    this.lastTerminal = previous.last_terminal
    this.failureTerminal = previous.failure_terminal
    // Carry the debt across a restart. Records written before this field existed carry the signal
    // only in last_terminal, so adopt that too -- otherwise upgrading the fleet silently forgives
    // every debt outstanding at the moment of the roll.
    this.deliveryDebt = previous.delivery_debt
      ?? (previous.last_terminal?.delivered === false ? previous.last_terminal : undefined)
    if (previous.queue_count > 0 || previous.active_count > 0 || previous.state === 'queued' || previous.state === 'running') {
      const at = iso(this.now())
      const interrupted: WorkerTerminalMetadata = { outcome: 'restart-recovery', at, delivered: false, ...(previous.active_job_ref ? { job_ref: previous.active_job_ref } : {}) }
      this.lastTerminal = interrupted
      this.deliveryDebt ??= interrupted
      this.queued.clear()
      this.queuedRevisions.clear()
      this.active.clear()
      this.phaseSince.clear()
      this.terminalAt = at
      this.runtimeReady = false
      // The job died with the old process; this worker did not. It records the loss, the channel
      // sends the requester an interruption notice, and the worker starts clean.
      this.touch(this.cleanup.reusable ? 'starting' : 'terminal', 'restart-active-work-interrupted')
      return 'active-interrupted'
    }
    if (previous.state === 'draining') {
      // An UNDELIVERED terminal must not keep a cleanly-shut-down worker closed forever (task 11162):
      // queue_count and active_count are the authoritative statement that nothing is pending, and
      // interrupted work takes the branch above.
      const cleanReusableShutdown = this.cleanup.reusable && previous.cleanup.reusable &&
        previous.reason === 'shutdown' && previous.queue_count === 0 && previous.active_count === 0
      if (cleanReusableShutdown) {
        this.drainRequestedAt = undefined
        this.terminalAt = undefined
        this.runtimeReady = false
        this.touch('starting', 'restart-shutdown-recovery')
        return 'shutdown-recovery'
      }
      // An operator or launcher drain is a decision, not a fault. It survives a restart and is
      // released through its own path (worker_drain_release.ts, or the drain intent key).
      this.drainRequestedAt = previous.drain_requested_at
      this.touch('draining', previous.reason ?? 'restart-draining')
      return 'draining'
    }
    if (previous.state === 'terminal' && !this.cleanup.reusable) {
      this.terminalAt = previous.terminal_at
      this.touch('terminal', previous.reason ?? 'restart-terminal')
      return 'terminal'
    }
    if (previous.state === 'error' && !this.cleanup.reusable) {
      // A non-reusable worker ran its one job; the launcher retires it on the recorded evidence.
      this.terminalAt = previous.terminal_at
      this.touch('error', previous.reason ?? 'restart-error')
      return 'error'
    }
    if (previous.state === 'error' || previous.state === 'terminal') {
      // A reusable worker restarts clean from ANY error or drained terminal. The evidence
      // (last_terminal, failure_terminal, delivery_debt) is kept; the refusal is not. This replaces
      // the reason allow-lists, the credential-revision gate and the operator-only latch clear
      // (A2A_WORKER_CLEAR_LATCHED_ERROR).
      this.terminalAt = undefined
      this.runtimeReady = false
      this.touch('starting', previous.state === 'error' ? 'restart-error-recovered' : 'restart-terminal-recovered')
      return 'recoverable-error'
    }
    this.touch('starting', 'restart-clean')
    return 'clean'
  }

  /** Clear the delivery debt unconditionally. Kept for explicit operator reconciliation. */
  reconcileDeliveryDebt(): WorkerTerminalMetadata | undefined {
    const debt = this.deliveryDebt
    this.deliveryDebt = undefined
    if (debt) this.touch(undefined, this.reason)
    return debt
  }

  deliveryDebtOutstanding(): boolean { return !!this.deliveryDebt }

  /**
   * Record that the outcome of `jobRef` reached its requester after all (a background redelivery or
   * an interruption notice). Clears the matching debt and marks the matching last terminal delivered.
   */
  settleDeliveryDebt(jobRef: string): boolean {
    let changed = false
    if (this.deliveryDebt?.job_ref === jobRef) {
      this.deliveryDebt = undefined
      changed = true
    }
    if (this.lastTerminal?.job_ref === jobRef && this.lastTerminal.delivered === false) {
      this.lastTerminal = { ...this.lastTerminal, delivered: true }
      changed = true
    }
    if (changed) this.touch(undefined, this.reason)
    return changed
  }

  /** Publish when the next background redelivery runs, or clear it when none is scheduled. */
  setDeliveryRetryAt(atMs: number | undefined): void {
    const next = atMs === undefined || !Number.isFinite(atMs) ? undefined : iso(atMs)
    if (next === this.deliveryRetryAt) return
    this.deliveryRetryAt = next
    this.touch(undefined, this.reason)
  }

  /**
   * Write off a debt that nothing retries any more once it is older than the retention window.
   * Returns the debt so the caller can log it; the debt is evidence, the log keeps it.
   */
  expireDeliveryDebt(): WorkerTerminalMetadata | undefined {
    const debt = this.deliveryDebt
    if (!debt || this.deliveryRetryAt) return undefined
    if (this.now() - Date.parse(debt.at) < this.policy.deliveryDebtRetentionMs) return undefined
    this.deliveryDebt = undefined
    this.touch(undefined, this.reason)
    return debt
  }

  markReady(): void {
    this.runtimeReady = true
    this.readyAt ??= iso(this.now())
    if (this.state === 'starting') { this.failureTerminal = undefined; this.touch('idle', 'ready') }
    else this.touch(undefined, this.reason)
  }

  /**
   * A Redis/control-plane fault removes admission immediately without claiming
   * that tracked work terminated. In-flight counts remain authoritative so the
   * drain/reaper path can never mistake an active worker for idle capacity.
   */
  degradeControlPlane(reason: string): boolean {
    const clean = cleanReason(reason) ?? 'control-plane-unavailable'
    if (!RECOVERABLE_CONTROL_REASONS.has(clean)) return false
    if (this.state === 'terminal') return false
    if (this.state === 'error' && !RECOVERABLE_CONTROL_REASONS.has(this.reason ?? '')) return false
    this.runtimeReady = false
    if (this.hasWork() || this.state === 'draining') this.touch(undefined, clean)
    else this.touch('error', clean)
    return true
  }

  /** Restore admission after the caller has proven runtime and presence health. A backoff `error`
   * reopens through recoveryDue()/completeRecovery() instead, at its published retry_at. An
   * undelivered terminal no longer blocks this: a debt is data, retried in the background. */
  confirmRuntimeHealthy(): boolean {
    if (this.state === 'idle' && this.runtimeReady) return false
    if (!this.cleanup.reusable || !this.readyAt || this.drainRequestedAt) return false
    if (this.hasWork()) return false
    if (this.state === 'terminal' || this.state === 'draining') return false
    if (this.state === 'error' && !RECOVERABLE_CONTROL_REASONS.has(this.reason ?? '')) return false
    if (this.state !== 'starting' && this.state !== 'idle' && this.state !== 'error') return false
    this.runtimeReady = true
    this.touch('idle', 'control-plane-recovered')
    return true
  }

  /** What the recovery loop must do for a worker in backoff: nothing yet, reopen, or probe first. */
  recoveryDue(): 'none' | 'reopen' | 'probe' {
    if (this.state !== 'error' || this.retryAtMs === undefined) return 'none'
    if (this.now() < this.retryAtMs) return 'none'
    return this.retryProbe ? 'probe' : 'reopen'
  }

  /**
   * How long the runtime health check of the current backoff has failed: from its first failed check
   * until now. Undefined when no check has failed, or when the worker waits for another reason.
   */
  runtimeHealthFailingForMs(): number | undefined {
    if (this.state !== 'error' || this.retryProbe !== 'runtime-health' || this.runtimeHealthFailingSinceMs === undefined) return undefined
    return this.now() - this.runtimeHealthFailingSinceMs
  }

  /** The probe a due backoff waits for, when recoveryDue() says `probe`. */
  recoveryProbe(): WorkerRecoveryProbe | undefined {
    return this.recoveryDue() === 'probe' ? this.retryProbe : undefined
  }

  /**
   * End a due backoff. A failed probe means the condition is still live: the worker stays closed
   * and publishes its next retry_at (the probe's hint, bounded by the backoff base and cap).
   * A missing probe result reopens: an unknown condition is not a live one.
   */
  completeRecovery(probe?: WorkerReadinessResult): boolean {
    if (this.recoveryDue() === 'none') return false
    const now = this.now()
    if (probe && !probe.ready) {
      this.failureStreak = Math.min(this.failureStreak + 1, MAX_FAILURE_STREAK)
      const backoff = workerRecoveryBackoffMs(this.failureStreak, this.policy.errorBackoffBaseMs, this.policy.errorBackoffMaxMs)
      const hint = typeof probe.retryAtMs === 'number' && Number.isFinite(probe.retryAtMs) ? probe.retryAtMs : now + backoff
      const probeKind = this.retryProbe ?? 'readiness'
      if (probeKind === 'runtime-health') this.runtimeHealthFailingSinceMs ??= now
      this.touch(undefined, this.reason)
      this.retryAtMs = Math.min(now + this.policy.errorBackoffMaxMs, Math.max(now + this.policy.errorBackoffBaseMs, hint))
      this.retryProbe = probeKind
      return false
    }
    this.runtimeReady = !!this.readyAt
    this.failureTerminal = undefined
    // A drain that was in force before the failure still holds: reopen into it, never into idle.
    if (this.drainRequestedAt) this.touch('draining', 'recovered-into-drain')
    else this.touch(this.runtimeReady ? this.workloadState() : 'starting', 'recovered-after-backoff')
    return true
  }

  /** Queued or running jobs old enough to need a liveness decision (see staleJobVerdict). */
  staleJobs(): WorkerStaleJobCandidate[] {
    const now = this.now()
    const out: WorkerStaleJobCandidate[] = []
    for (const [phase, jobs] of [['queued', this.queued], ['active', this.active]] as const) {
      for (const [jobId, jobRef] of jobs) {
        if (this.held.has(jobId)) continue
        const ageMs = now - (this.phaseSince.get(jobId) ?? now)
        if (ageMs >= this.policy.staleJobProbeAfterMs) out.push({ jobId, jobRef, phase, ageMs })
      }
    }
    return out
  }

  /**
   * Resolve a frozen job: record it as an undelivered `failed` terminal (the channel then sends the
   * requester an interruption notice) and free the slot. The worker is not proven broken, so it
   * reopens without a backoff.
   */
  resolveStaleJob(jobId: string): WorkerTerminalMetadata | undefined {
    const ref = this.active.get(jobId) ?? this.queued.get(jobId)
    if (!ref) return undefined
    this.forget(jobId)
    const at = iso(this.now())
    const terminal: WorkerTerminalMetadata = { outcome: 'failed', at, delivered: false, job_ref: ref }
    this.lastTerminal = terminal
    this.deliveryDebt ??= terminal
    this.terminalAt = at
    this.settleAfterJob('stale-job-resolved')
    return terminal
  }

  /**
   * The job's terminal is decided (and sent, or owed), but its runtime may still execute it: an
   * interrupt that failed after the turn started is the case in hand (codex_gateway.ts). The slot
   * stays occupied, so admission stays closed, until the runtime reports the turn ended
   * (releaseHeldJob). The record publishes the next check as `retry_at`. No latch: the channel
   * releases the job as soon as the runtime liveness answer is `false`.
   */
  hold(jobId: string, outcome: Exclude<WorkerTerminalOutcome, 'rejected' | 'restart-recovery'>, delivered: boolean, reason: string): boolean {
    const ref = this.active.get(jobId) ?? this.queued.get(jobId)
    if (!ref) return false
    if (this.queued.delete(jobId)) {
      this.queuedRevisions.delete(jobId)
      this.active.set(jobId, ref)
      this.phaseSince.set(jobId, this.now())
    }
    const at = iso(this.now())
    const terminal: WorkerTerminalMetadata = { outcome, at, delivered, job_ref: ref }
    this.lastTerminal = terminal
    this.terminalAt = at
    if (!delivered) this.deliveryDebt ??= terminal
    this.held.set(jobId, { checkAtMs: this.now() + this.policy.errorBackoffBaseMs, attempts: 1 })
    this.touch(this.workState(), reason)
    return true
  }

  heldJobs(): WorkerHeldJob[] {
    const now = this.now()
    return [...this.held].map(([jobId, hold]) => ({
      jobId, jobRef: this.active.get(jobId)!, checkAtMs: hold.checkAtMs, ageMs: now - (this.phaseSince.get(jobId) ?? now),
      ...(hold.budgetGraceUntilMs === undefined ? {} : { budgetGraceUntilMs: hold.budgetGraceUntilMs }),
    }))
  }

  /** Every running job (held or not) and its age in the running phase. */
  activeJobs(): WorkerActiveJob[] {
    const now = this.now()
    return [...this.active].map(([jobId, jobRef]) => {
      const grace = this.held.get(jobId)?.budgetGraceUntilMs
      return { jobId, jobRef, ageMs: now - (this.phaseSince.get(jobId) ?? now), ...(grace === undefined ? {} : { budgetGraceUntilMs: grace }) }
    })
  }

  /**
   * The job ran past its budget (PR 711 review round 2, finding 1). Its terminal is decided now:
   * `timeout`, owed until the channel's notice settles it. The job is held: its slot stays occupied
   * while the runtime interrupts it, for at most `graceMs`; after that the channel restarts the
   * runtime. Returns true when this call decided the terminal (a job held earlier already has one).
   */
  exceedBudget(jobId: string, graceMs: number): boolean {
    if (!this.active.has(jobId)) return false
    const decided = !this.held.has(jobId)
    if (decided) this.hold(jobId, 'timeout', false, 'job-budget-exceeded')
    const hold = this.held.get(jobId)!
    hold.budgetGraceUntilMs ??= this.now() + graceMs
    this.touch(undefined, 'job-budget-exceeded')
    return decided
  }

  /** Every tracked job ran past its budget and its grace ended: nothing left is live work. */
  allWorkOverdue(): boolean {
    if (!this.hasWork() || this.queued.size > 0) return false
    const now = this.now()
    for (const jobId of this.active.keys()) {
      const grace = this.held.get(jobId)?.budgetGraceUntilMs
      if (grace === undefined || now < grace) return false
    }
    return true
  }

  /** The runtime still reports the held job live at its check time: publish the next, later check. */
  extendHold(jobId: string): void {
    const hold = this.held.get(jobId)
    if (!hold) return
    hold.attempts = Math.min(hold.attempts + 1, MAX_FAILURE_STREAK)
    hold.checkAtMs = this.now() + workerRecoveryBackoffMs(hold.attempts, this.policy.errorBackoffBaseMs, this.policy.errorBackoffMaxMs)
    this.touch(undefined, this.reason)
  }

  /** The runtime reports the held job ended: free its slot. Its terminal was recorded by hold(). */
  releaseHeldJob(jobId: string): boolean {
    if (!this.held.has(jobId)) return false
    this.forget(jobId)
    this.settleAfterJob('held-job-ended')
    return true
  }

  /** Drop a reservation whose durable publication failed before execution. */
  releaseReservation(jobId: string): boolean {
    if (!this.queued.has(jobId)) return false
    this.forget(jobId)
    if (!this.hasWork() && this.state !== 'draining' && this.state !== 'error') {
      this.touch(this.runtimeReady ? 'idle' : 'error', this.runtimeReady ? 'reservation-released' : 'lifecycle-publish-failed')
    } else {
      // Removing a reservation is itself a lifecycle transition even when a
      // drain keeps the state name unchanged. Advance the revision so an older
      // queued/draining publication can never validate after this cleanup.
      this.touch(undefined, this.reason)
    }
    return true
  }

  canAccept(): boolean {
    return this.snapshot().can_accept_jobs
  }

  /** Reserve terminal delivery before any asynchronous admission/policy read. */
  beginRequestDelivery(requestId: string): void {
    this.requestDeliveries.set(requestId, this.jobRef(requestId))
    this.touch(undefined, this.reason)
  }

  /** Admit one request while excluding only its own pending delivery reservation. */
  queueRequest(requestId: string): { ok: true } | { ok: false; reason: string } {
    const delivery = this.requestDeliveries.get(requestId)
    if (!delivery) return { ok: false, reason: 'reservation-lost' }
    // This synchronous section cannot publish an unreserved snapshot or admit another
    // request between removing and restoring this conversation's delivery coverage.
    this.requestDeliveries.delete(requestId)
    try { return this.queue(requestId) }
    finally { this.requestDeliveries.set(requestId, delivery) }
  }

  /**
   * Persist delivery debt even when drain/capacity refused the model job. An undelivered reply is a
   * debt, not a reason to close admission.
   */
  finishRequestDelivery(requestId: string, delivered: boolean): void {
    const ref = this.requestDeliveries.get(requestId)
    if (!ref) return
    this.requestDeliveries.delete(requestId)
    if (this.queued.has(requestId) || this.active.has(requestId)) {
      this.finish(requestId, 'completed', delivered)
      return
    }
    const terminal: WorkerTerminalMetadata = { outcome: 'rejected', at: iso(this.now()), delivered, job_ref: ref }
    if (!delivered) {
      this.deliveryDebt ??= terminal
      this.lastTerminal = terminal
      // An error backoff or a drain keeps its own reason: the drain reason is what its release checks.
      this.touch(this.workState(), this.state === 'error' || this.drainRequestedAt ? this.reason : 'rejection-delivery-retrying')
    } else this.touch(undefined, this.reason)
  }

  queue(jobId: string): { ok: true } | { ok: false; reason: string } {
    if (this.queued.has(jobId) || this.active.has(jobId)) return { ok: false, reason: 'job-already-reserved' }
    if (!this.canAccept()) return { ok: false, reason: ['idle', 'queued', 'running'].includes(this.state) ? 'capacity-unavailable' : `lifecycle-${this.state}` }
    const ref = this.jobRef(jobId)
    this.queued.set(jobId, ref)
    this.phaseSince.set(jobId, this.now())
    this.queuedAt = iso(this.now())
    this.touch(this.workState(), 'job-queued')
    this.queuedRevisions.set(jobId, this.revision)
    return { ok: true }
  }

  start(jobId: string): boolean {
    const ref = this.queued.get(jobId)
    if (!ref) return false
    this.queued.delete(jobId)
    this.queuedRevisions.delete(jobId)
    this.active.set(jobId, ref)
    this.phaseSince.set(jobId, this.now())
    this.runningAt = iso(this.now())
    this.touch(this.workState(), this.drainRequestedAt ? 'draining-active' : this.state === 'error' ? this.reason : 'job-running')
    return true
  }

  /**
   * A rejection always returns the worker to admission. An UNDELIVERED rejection is recorded as a
   * debt (the channel retries the notice in the background); it no longer latches `error`.
   */
  reject(jobId: string, delivered = true): void {
    const ref = this.queued.get(jobId) ?? this.active.get(jobId)
    // A capacity rejection that never reserved this tracker must not rewrite an
    // unrelated running/queued lifecycle (or turn starting into idle).
    if (!ref) return
    this.forget(jobId)
    const at = iso(this.now())
    const terminal: WorkerTerminalMetadata = { outcome: 'rejected', at, delivered, job_ref: ref }
    this.lastTerminal = terminal
    if (!delivered) this.deliveryDebt ??= terminal
    if (this.drainRequestedAt && this.state !== 'error') this.touch('draining', 'rejected-while-draining')
    else this.touch(this.workState(), this.state === 'error' ? this.reason : delivered ? 'job-rejected' : 'rejection-delivery-retrying')
  }

  /**
   * `fault` classifies a `failed` outcome and is supplied by the runtime that actually saw the
   * error (see codexTerminalFault in codex_gateway.ts). It is ignored for every other outcome.
   *
   * `delivered` no longer decides admission. An undelivered terminal is recorded as
   * the sticky delivery debt and redelivered in the background; the worker takes the path its
   * outcome selects. A credential failure backs off like a runtime failure; a newer signed
   * credential revision ends that backoff early (observeCredentialRevision).
   */
  finish(jobId: string, outcome: Exclude<WorkerTerminalOutcome, 'rejected' | 'restart-recovery'>, delivered: boolean, fault?: WorkerTerminalFault, requirement: WorkerRecoveryRequirement = {}): void {
    // A held job already has its terminal (hold()). The runtime's own end of the turn only frees
    // the slot; it must not replace the terminal the requester actually received.
    if (this.releaseHeldJob(jobId)) return
    const tracked = this.active.has(jobId) || this.queued.has(jobId)
    const ref = this.publicJobRef(jobId)
    this.forget(jobId)
    const at = iso(this.now())
    // Only `failed` carries a fault. Attaching one to a completed/timeout/cancelled terminal would
    // publish a classification that nothing derives a decision from.
    const credentialFailure = outcome === 'failed' && requirement.requiresCredentialChange === true
    const cleanFault = credentialFailure ? 'runtime'
      : outcome === 'failed' && (WORKER_TERMINAL_FAULTS as readonly unknown[]).includes(fault) ? fault : undefined
    const recovery = credentialFailure ? { recovery: 'credential-change' as const, credential_revision: this.credentialRevision } : {}
    const terminal: WorkerTerminalMetadata = { outcome, at, delivered, ...(cleanFault ? { fault: cleanFault } : {}), job_ref: ref, ...recovery }
    this.lastTerminal = terminal
    this.terminalAt = at
    // Delivered runtime failure proof survives a later concurrent success.
    if (outcome === 'failed' && delivered && cleanFault !== ENVIRONMENTAL_TERMINAL_FAULT && cleanFault !== JOB_TERMINAL_FAULT) {
      if (credentialFailure) this.failureTerminal = terminal
      else this.failureTerminal ??= terminal
    }
    // Sticky: record the FIRST undelivered terminal and never let a later one replace it
    // (PR 138 security review, task 11162).
    if (!delivered) this.deliveryDebt ??= terminal
    // A late terminal for a job this tracker already resolved (stale-job sweep) must not rewrite
    // the state of work that is still in flight.
    if (!tracked && this.hasWork()) {
      this.touch(undefined, this.reason)
      return
    }
    // A concurrent job ended while the worker is in a backoff: the backoff keeps its retry_at.
    if (this.state === 'error') { this.touch(undefined, this.reason); return }
    if (this.drainRequestedAt || this.cleanup.retire_after_terminal || !this.cleanup.reusable) {
      if (this.active.size || this.queued.size || this.requestDeliveries.size) {
        this.drainRequestedAt ??= at
        this.touch('draining', outcome)
        return
      }
      this.touch('terminal', delivered ? outcome : 'terminal-delivery-retrying')
      return
    }
    const suffix = delivered ? '' : '-delivery-retrying'
    if (outcome === 'completed') {
      this.failureStreak = 0
      this.touch(this.workState(), `reusable-after-success${suffix}`)
      return
    }
    // Same posture reject() takes for a rejection: the job ended, no work is outstanding, and a
    // reusable worker stays available. See NON_FAULT_TERMINAL_OUTCOMES.
    if (NON_FAULT_TERMINAL_OUTCOMES.has(outcome)) {
      this.touch(this.workState(), `reusable-after-${outcome}${suffix}`)
      return
    }
    // `failed`. A JOB fault (a refusal of this one job) says nothing against the worker: it reopens at
    // once. Admission still needs runtime_ready, so a control fault seen during the job keeps the
    // worker closed until confirmRuntimeHealthy() proves it healthy again.
    if (cleanFault === JOB_TERMINAL_FAULT) {
      this.touch(this.workState(), `reusable-after-job-failure${suffix}`)
      return
    }
    // A credential fault waits for the backoff or a newer credential revision; a runtime
    // health check cannot prove a credential repaired. An ENVIRONMENTAL fault (an exhausted usage
    // limit, agent-1 2026-08-16) lasts until its window ends: back off and reopen only when the
    // readiness probe passes. A runtime or unclassified fault backs off and reopens at retry_at,
    // after the runtime health probe when the runtime has one. None of them latches.
    if (credentialFailure) {
      this.enterBackoff('credential-failure-backoff')
      return
    }
    if (cleanFault === ENVIRONMENTAL_TERMINAL_FAULT) {
      this.enterBackoff('environment-failure-backoff', 'readiness')
      return
    }
    this.enterBackoff('runtime-failure-backoff', this.runtimeFailureProbe())
  }

  drain(reason: WorkerDrainIntent['reason'] | string, requestedAt?: string): boolean {
    // Terminal/error refuse a drain. A drain intent that arrives during an `error` backoff applies
    // at the next heartbeat after the worker reopens, because the channel re-reads the intent key.
    if (this.state === 'terminal' || this.state === 'error') return false
    this.drainRequestedAt ??= cleanTimestamp(requestedAt) ?? iso(this.now())
    const next = cleanReason(reason) ?? 'draining'
    // A SHUTDOWN must not overwrite a drain that is already in force for another reason.
    //
    // codex_gateway.ts and claude_gateway.ts call drainWorker('shutdown') on SIGTERM regardless of
    // current state, so an operator-drained worker would get `reason=shutdown` written over
    // `operator` on the way down, and the restart would silently undo the operator's decision
    // (agent-code-reviewer, PR 138). Shutdown is the weakest reason, so it never wins over an
    // existing one. Any other reason may still escalate a shutdown drain.
    const keepExisting = this.state === 'draining' && next === 'shutdown' && this.reason !== 'shutdown'
    this.touch('draining', keepExisting ? this.reason : next)
    return true
  }

  /**
   * The runtime that executed the tracked jobs is gone, or this process is about to exit: every job
   * dies with it. Each one is recorded as an undelivered `failed` terminal (the channel tells its
   * requester once), and a reusable worker backs off. A held job already has its terminal and is
   * dropped. Returns the ended job ids.
   *
   * A job whose runtime may still execute it while this process continues is held (hold()), never
   * failed (PR 711 review findings 5 and round-2 finding 2).
   */
  fail(reason: string): string[] {
    const endedJobIds = [...this.active.keys(), ...this.queued.keys()].filter((jobId) => !this.held.has(jobId))
    const at = iso(this.now())
    // A Cortex request lane with no model job still owes its requester a reply (release-01.10.06a).
    const jobRef = endedJobIds.length ? this.publicJobRef(endedJobIds[0]!)
      : this.hasWork() ? undefined : this.requestDeliveries.values().next().value
    if (jobRef) {
      const terminal: WorkerTerminalMetadata = { outcome: 'failed', at, delivered: false, job_ref: jobRef }
      this.lastTerminal = terminal
      this.deliveryDebt ??= terminal
      this.terminalAt = at
    }
    this.queued.clear()
    this.queuedRevisions.clear()
    this.active.clear()
    this.phaseSince.clear()
    this.held.clear()
    this.runtimeReady = false
    this.enterBackoff(cleanReason(reason) ?? 'runtime-error', this.runtimeFailureProbe())
    return endedJobIds
  }

  /**
   * This process exits now. The record says `terminal`, so the launcher reaper retires an exited
   * worker that will not restart (RestartPolicy no) on its terminal evidence, and a reusable worker
   * that does restart reopens through recover(). Needs a recorded terminal and no tracked work.
   */
  markProcessExit(reason: string): boolean {
    if (this.hasWork() || !this.lastTerminal) return false
    this.terminalAt ??= iso(this.now())
    this.touch('terminal', cleanReason(reason) ?? 'process-exit')
    return true
  }
}
