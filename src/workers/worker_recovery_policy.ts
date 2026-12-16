// Worker self-recovery tunables.
//
// A worker never stays closed because of a past fault. Every timer that decides WHEN it reopens,
// retries a delivery, gives up on a frozen job or restarts on a dead bus is one of the fields below.
// Each field has a safe default and validated bounds, and the live value comes from the signed
// runtime configuration plane (DB -> Redis projection), read again every `policy_refresh_ms`. An
// absent, unreadable or out-of-bounds value keeps the default (or the last good value) and is
// reported; it never blocks admission.
import { bindDirectRequester, resolveConfigEntry, type RuntimeConfigResolver, type RuntimeConfigSnapshot } from '../runtime/runtime_config_plane.ts'

export type WorkerRecoveryPolicy = {
  /** First automatic retry after a runtime or environment failure. */
  errorBackoffBaseMs: number
  /** Cap for the doubling retry delay; the worker never waits longer than this to retry. */
  errorBackoffMaxMs: number
  /** First background redelivery of an undelivered terminal or interruption notice. */
  deliveryRetryBaseMs: number
  /** Cap for the doubling redelivery delay. */
  deliveryRetryMaxMs: number
  /** Redelivery attempts before the debt stays as data only. */
  deliveryRetryMaxAttempts: number
  /** Age after which an outstanding debt that nothing retries is written off (logged). */
  deliveryDebtRetentionMs: number
  /** Age after which a queued or running job is checked for liveness. */
  staleJobProbeAfterMs: number
  /** Age after which a job whose runtime cannot report liveness is resolved. A live job never is. */
  staleJobMaxMs: number
  /**
   * Longest time one job may run, live or not. Never below the budget the runtime declares (turn
   * timeout x turns). Past it the runtime interrupts the job and the requester gets one terminal.
   */
  jobBudgetMs: number
  /** Time an interrupted over-budget job gets to end before the runtime is restarted. */
  jobBudgetGraceMs: number
  /** Continuous bus failure or presence conflict before the process asks to be restarted. */
  busUnrecoverableMs: number
  /** A runtime health check that keeps failing for this long, with no work running, restarts the runtime. */
  runtimeHealthFailingMaxMs: number
  /** Bound for one readiness, fresh-bus or policy probe. */
  probeTimeoutMs: number
  /** Interval between two reads of this policy from the configuration plane. */
  policyRefreshMs: number
  /** First retry of a bus-dependent startup or publish step (bus_startup_retry.ts, ticket 13656). */
  busRetryBaseMs: number
  /** Cap for the doubling bus retry delay; a bus fault never waits longer than this per attempt. */
  busRetryMaxMs: number
}

type PolicyField = { key: string; def: number; min: number; max: number }

/** Configuration-plane key, safe default and accepted bounds for each tunable. */
export const WORKER_RECOVERY_FIELDS: Readonly<Record<keyof WorkerRecoveryPolicy, PolicyField>> = Object.freeze({
  errorBackoffBaseMs: { key: 'worker.recovery.error_backoff_base_ms', def: 15_000, min: 1_000, max: 3_600_000 },
  errorBackoffMaxMs: { key: 'worker.recovery.error_backoff_max_ms', def: 900_000, min: 1_000, max: 86_400_000 },
  deliveryRetryBaseMs: { key: 'worker.recovery.delivery_retry_base_ms', def: 5_000, min: 100, max: 600_000 },
  deliveryRetryMaxMs: { key: 'worker.recovery.delivery_retry_max_ms', def: 300_000, min: 100, max: 3_600_000 },
  deliveryRetryMaxAttempts: { key: 'worker.recovery.delivery_retry_max_attempts', def: 40, min: 1, max: 1_000 },
  deliveryDebtRetentionMs: { key: 'worker.recovery.delivery_debt_retention_ms', def: 604_800_000, min: 3_600_000, max: 2_592_000_000 },
  staleJobProbeAfterMs: { key: 'worker.recovery.stale_job_probe_after_ms', def: 600_000, min: 10_000, max: 86_400_000 },
  // Applies only to a job whose runtime cannot report liveness, and never below the job budget the
  // runtime declares (staleJobVerdict). The floor keeps one plane write from ending real work early.
  staleJobMaxMs: { key: 'worker.recovery.stale_job_max_ms', def: 43_200_000, min: 3_600_000, max: 604_800_000 },
  // 16 h = two 8 h fleet turns. The effective budget is the larger of this value and the runtime's own.
  jobBudgetMs: { key: 'worker.recovery.job_budget_ms', def: 57_600_000, min: 3_600_000, max: 604_800_000 },
  jobBudgetGraceMs: { key: 'worker.recovery.job_budget_grace_ms', def: 120_000, min: 10_000, max: 3_600_000 },
  busUnrecoverableMs: { key: 'worker.recovery.bus_unrecoverable_ms', def: 300_000, min: 30_000, max: 86_400_000 },
  // Release-01.10.06a runtimes reopen after a runtime failure only on a passing health check. A check
  // that keeps failing for this long, with no work running, restarts the runtime.
  runtimeHealthFailingMaxMs: { key: 'worker.recovery.runtime_health_failing_max_ms', def: 1_800_000, min: 60_000, max: 86_400_000 },
  probeTimeoutMs: { key: 'worker.recovery.probe_timeout_ms', def: 5_000, min: 100, max: 60_000 },
  policyRefreshMs: { key: 'worker.recovery.policy_refresh_ms', def: 60_000, min: 5_000, max: 3_600_000 },
  // Epic 10224 design note: 250 ms initial delay, 30 s cap. A long outage keeps retrying at the cap.
  busRetryBaseMs: { key: 'worker.recovery.bus_retry_base_ms', def: 250, min: 100, max: 60_000 },
  busRetryMaxMs: { key: 'worker.recovery.bus_retry_max_ms', def: 30_000, min: 1_000, max: 900_000 },
})

export type WorkerRecoveryPolicyRead = {
  policy: WorkerRecoveryPolicy
  /** `defaults`: no configuration plane for this process. `plane`: read from a verified snapshot. */
  source: 'defaults' | 'plane'
  revision?: number
  /** Configuration keys whose value was refused and replaced by its default. */
  rejected: string[]
}

function fieldValue(raw: unknown, field: PolicyField): number | undefined {
  return typeof raw === 'number' && Number.isInteger(raw) && raw >= field.min && raw <= field.max ? raw : undefined
}

/**
 * Build a complete policy from partial raw values. An absent value takes its default; an invalid one
 * takes its default and is reported. A cap below its base is raised to the base and reported.
 */
export function sanitizeWorkerRecoveryPolicy(raw: Partial<Record<keyof WorkerRecoveryPolicy, unknown>> = {}): { policy: WorkerRecoveryPolicy; rejected: string[] } {
  const policy = {} as WorkerRecoveryPolicy
  const rejected: string[] = []
  for (const [name, field] of Object.entries(WORKER_RECOVERY_FIELDS) as [keyof WorkerRecoveryPolicy, PolicyField][]) {
    const value = fieldValue(raw[name], field)
    if (raw[name] !== undefined && value === undefined) rejected.push(field.key)
    policy[name] = value ?? field.def
  }
  const raise = (cap: keyof WorkerRecoveryPolicy, floor: keyof WorkerRecoveryPolicy): void => {
    if (policy[cap] >= policy[floor]) return
    rejected.push(WORKER_RECOVERY_FIELDS[cap].key)
    policy[cap] = policy[floor]
  }
  raise('errorBackoffMaxMs', 'errorBackoffBaseMs')
  raise('deliveryRetryMaxMs', 'deliveryRetryBaseMs')
  raise('staleJobMaxMs', 'staleJobProbeAfterMs')
  raise('busRetryMaxMs', 'busRetryBaseMs')
  return { policy, rejected }
}

export const DEFAULT_WORKER_RECOVERY_POLICY: WorkerRecoveryPolicy = Object.freeze(sanitizeWorkerRecoveryPolicy().policy)

/**
 * Merge a plane read into the last good policy: each field whose plane value was refused keeps its
 * last good value instead of the default. The result is sanitized again, so a kept cap never sits
 * below a new base. `kept` names the refused keys for the caller's log line.
 */
export function keepLastGoodForRejected(
  read: Pick<WorkerRecoveryPolicyRead, 'policy' | 'rejected'>,
  lastGood: WorkerRecoveryPolicy,
): { policy: WorkerRecoveryPolicy; kept: string[] } {
  const refused = new Set(read.rejected)
  const raw = { ...read.policy }
  for (const [name, field] of Object.entries(WORKER_RECOVERY_FIELDS) as [keyof WorkerRecoveryPolicy, PolicyField][]) {
    if (refused.has(field.key)) raw[name] = lastGood[name]
  }
  const { policy, rejected } = sanitizeWorkerRecoveryPolicy(raw)
  return { policy, kept: [...new Set([...read.rejected, ...rejected])] }
}

/**
 * Delay before retry number `attempt` (1 = first retry): doubling from the base, never above the cap.
 * The exponent is clamped so a long failure streak cannot overflow to Infinity.
 */
export function workerRecoveryBackoffMs(attempt: number, baseMs: number, maxMs: number): number {
  const exponent = Math.max(0, Math.min(Math.trunc(attempt) - 1, 30))
  return Math.min(maxMs, baseMs * 2 ** exponent)
}

/** Resolve every tunable for one agent from a verified snapshot. Pure; used by the reader below and by tests. */
export function resolveWorkerRecoveryPolicy(snapshot: RuntimeConfigSnapshot, agentId: string, nowMs = Date.now()): { policy: WorkerRecoveryPolicy; rejected: string[] } {
  const requester = bindDirectRequester(agentId)
  const raw: Partial<Record<keyof WorkerRecoveryPolicy, unknown>> = {}
  for (const [name, field] of Object.entries(WORKER_RECOVERY_FIELDS) as [keyof WorkerRecoveryPolicy, PolicyField][]) {
    const resolved = resolveConfigEntry(snapshot, requester, field.key, `agent:${agentId}`, nowMs)
    if (resolved.found) raw[name] = resolved.value
  }
  return sanitizeWorkerRecoveryPolicy(raw)
}

/**
 * Apply a signed per-worker override of the first runtime-failure backoff (the Codex worker setting
 * `errorRecoveryBackoffMs`). The value passes the same bounds as the plane key; an invalid value
 * keeps the current base and is reported.
 */
export function withErrorBackoffBase(read: WorkerRecoveryPolicyRead, baseMs: unknown): WorkerRecoveryPolicyRead {
  if (baseMs === undefined) return read
  const field = WORKER_RECOVERY_FIELDS.errorBackoffBaseMs
  if (fieldValue(baseMs, field) === undefined) return { ...read, rejected: [...read.rejected, field.key] }
  const { policy, rejected } = sanitizeWorkerRecoveryPolicy({ ...read.policy, errorBackoffBaseMs: baseMs })
  return { ...read, policy, rejected: [...read.rejected, ...rejected] }
}

/**
 * Read the live policy. Returns null when the plane is configured but unreadable, so the caller keeps
 * its last good policy rather than snapping back to defaults during a bus fault.
 */
export async function readWorkerRecoveryPolicy(
  resolver: RuntimeConfigResolver | null,
  agentId: string,
  nowMs = Date.now(),
): Promise<WorkerRecoveryPolicyRead | null> {
  if (!resolver) return { policy: DEFAULT_WORKER_RECOVERY_POLICY, source: 'defaults', rejected: [] }
  const projection = await resolver.readConfiguration()
  if (!projection.ok) return null
  try {
    const { policy, rejected } = resolveWorkerRecoveryPolicy(projection.snapshot, agentId, nowMs)
    return { policy, source: 'plane', revision: projection.snapshot.revision, rejected }
  } catch {
    // bindDirectRequester refuses an id outside the token grammar; such an id has no plane rows.
    return { policy: DEFAULT_WORKER_RECOVERY_POLICY, source: 'defaults', rejected: [] }
  }
}
