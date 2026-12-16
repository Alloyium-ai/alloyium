// Startup budget preflight that waits instead of crash-looping (incident 2026-11-25).
//
// A managed Codex gateway reads its signed budget ceiling before it joins the bus. It used to
// throw when the read failed, so a store that was unavailable for one boot became an exit, a
// container restart and the same failure again: 1000+ restarts per worker in one afternoon.
//
// Rule here: an unavailable store at startup is transient. The gateway retries with the shared
// bus retry backoff (worker.recovery.bus_retry_* on the configuration plane, defaults when the
// plane cannot be read). When the backoff window reaches its cap, the gateway reports a degraded
// state once and keeps probing at the cap. It stays off the bus, so it admits no work, and it
// never exits for this reason. The operator probe `--check-budget-config` still fails fast.
import {
  DEFAULT_WORKER_RECOVERY_POLICY,
  workerRecoveryBackoffMs,
  type WorkerRecoveryPolicy,
  type WorkerRecoveryPolicyRead,
} from '../workers/worker_recovery_policy.ts'

export type PreflightRetryPolicy = { baseMs: number; maxMs: number }

export type BudgetPreflightDeps = {
  /** One read of the signed ceiling; null when the store or the key is unavailable. */
  read: () => Promise<number | null>
  /** Read before every delay, so a plane change applies without a restart. */
  policy: () => Promise<PreflightRetryPolicy>
  /** One JSON line per event. */
  log: (line: string) => void
  sleep?: (ms: number) => Promise<void>
  random?: () => number
}

/** Delay before retry `attempt`: uniform in [base, window], where the window doubles to the cap. */
export function preflightRetryDelayMs(attempt: number, policy: PreflightRetryPolicy, random: () => number = Math.random): number {
  const window = workerRecoveryBackoffMs(attempt, policy.baseMs, policy.maxMs)
  const r = Math.min(1, Math.max(0, random()))
  return Math.round(policy.baseMs + r * (window - policy.baseMs))
}

/** True once the backoff window of `attempt` is at its cap: retries no longer speed up. */
export function preflightDegraded(attempt: number, policy: PreflightRetryPolicy): boolean {
  return workerRecoveryBackoffMs(attempt, policy.baseMs, policy.maxMs) >= policy.maxMs
}

/** Wait until the signed budget ceiling is readable. Never throws for an unavailable store. */
export async function awaitCodexBudgetConfig(key: string, deps: BudgetPreflightDeps): Promise<number> {
  const sleep = deps.sleep ?? ((ms: number) => Bun.sleep(ms))
  let degraded = false
  for (let attempt = 1; ; attempt++) {
    const ceiling = await deps.read().catch(() => null)
    if (ceiling !== null) {
      if (attempt > 1) deps.log(JSON.stringify({ event: 'codex_budget_preflight_recovered', key, attempts: attempt, was_degraded: degraded }))
      return ceiling
    }
    const policy = await deps.policy()
    if (!degraded && preflightDegraded(attempt, policy)) {
      degraded = true
      deps.log(JSON.stringify({ event: 'codex_gateway_degraded', reason: 'budget-config-unavailable', key, attempt, retry_cap_ms: policy.maxMs, admission: 'closed' }))
    }
    const delay = preflightRetryDelayMs(attempt, policy, deps.random)
    deps.log(JSON.stringify({ event: 'codex_budget_preflight_retry', key, attempt, delay_ms: delay, state: degraded ? 'degraded' : 'retrying' }))
    await sleep(delay)
  }
}

/**
 * The retry bounds from the worker recovery policy. A failed or null read keeps the last good
 * bounds (the defaults until the first good read), because the plane is often the thing that is
 * unavailable here.
 */
export function preflightRetryPolicyFrom(read: () => Promise<WorkerRecoveryPolicyRead | null>): () => Promise<PreflightRetryPolicy> {
  let last: WorkerRecoveryPolicy = DEFAULT_WORKER_RECOVERY_POLICY
  return async () => {
    const got = await read().catch(() => null)
    if (got) last = got.policy
    return { baseMs: last.busRetryBaseMs, maxMs: last.busRetryMaxMs }
  }
}
