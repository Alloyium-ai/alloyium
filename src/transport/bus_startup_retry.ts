// Bounded retry of bus-dependent steps for the taskboard event path (ticket 13656, follow-ups of
// 11929; epic 10224 REBOOT-2).
//
// After the 2026-11-09 nodea power loss, NATS refused to reload TASKBOARD_EVENTS for 9 hours. The
// bridge and the dispatcher exited on that recoverable bus fault ~540 times each. The bridge port
// stayed closed, so the taskboard sender burnt its delivery attempts. The dispatcher locked itself
// out on every second start with its own stale presence claim.
//
// Rule here: a recoverable bus fault never ends the process. The step is retried with a capped,
// jittered backoff whose bounds come from the shared worker recovery policy (runtime configuration
// plane keys worker.recovery.bus_retry_*). A fault that no retry can fix (configuration, unknown)
// still ends the process; the container restart policy stays the backstop.
import { sanitizeTaskboardError } from '../taskboard/taskboard_tools.ts'
import {
  DEFAULT_WORKER_RECOVERY_POLICY,
  keepLastGoodForRejected,
  workerRecoveryBackoffMs,
  type WorkerRecoveryPolicy,
  type WorkerRecoveryPolicyRead,
} from '../workers/worker_recovery_policy.ts'

export type BusRetryPolicy = { baseMs: number; maxMs: number }

export type BusFaultKind = 'bus' | 'fatal'

/** nats.js and Bun client error codes of a transport or readiness fault (client protocol names). */
const BUS_FAULT_CODES: ReadonlySet<string> = new Set([
  'CONNECTION_REFUSED', 'CONNECTION_CLOSED', 'CONNECTION_DRAINING', 'CONNECTION_TIMEOUT', 'DISCONNECT',
  'TIMEOUT', '503', '408',
  'ECONNREFUSED', 'ECONNRESET', 'EPIPE', 'ETIMEDOUT', 'EHOSTUNREACH', 'ENETUNREACH', 'EAI_AGAIN', 'ENOTFOUND',
  'ERR_REDIS_CONNECTION_CLOSED',
])

/**
 * JetStream API err_code values that a later attempt can clear (nats-server protocol constants):
 * 10047 insufficient storage resources, 10059 stream not found, 10008 JetStream temporarily
 * unavailable, 10023 JetStream not enabled for the account (server still starting).
 */
const RECOVERABLE_JETSTREAM_ERR_CODES: ReadonlySet<number> = new Set([10047, 10059, 10008, 10023])

/** Message text of the same faults, for errors that arrive wrapped or re-thrown as plain text. */
const BUS_FAULT_TEXT = /insufficient storage|stream not found|no responders|jetstream (?:not enabled|temporarily unavailable)|connection (?:refused|closed|lost|timeout)|socket closed|timed? ?out|a2a_not_started/i

type ErrorLike = { code?: unknown; message?: unknown; api_error?: { err_code?: unknown } }

/** Classify a startup or publish failure. Unknown faults are fatal: never retry what we cannot name. */
export function classifyBusFault(err: unknown): BusFaultKind {
  const e = (typeof err === 'object' && err !== null ? err : {}) as ErrorLike
  if (typeof e.code === 'string' && BUS_FAULT_CODES.has(e.code)) return 'bus'
  const errCode = e.api_error?.err_code
  if (typeof errCode === 'number' && RECOVERABLE_JETSTREAM_ERR_CODES.has(errCode)) return 'bus'
  const text = err instanceof Error ? err.message : String(err)
  return BUS_FAULT_TEXT.test(text) ? 'bus' : 'fatal'
}

/** One redacted line for a log: no credentials, no newlines, bounded length. */
export function describeFault(err: unknown, maxChars: number): string {
  const e = (typeof err === 'object' && err !== null ? err : {}) as ErrorLike
  const text = err instanceof Error ? err.message : String(err)
  const code = typeof e.code === 'string' && e.code ? `${e.code}: ` : ''
  return sanitizeTaskboardError(`${code}${text}`, maxChars) || 'unknown_error'
}

/** The bus retry bounds of a worker recovery policy. */
export function busRetryPolicyFrom(policy: WorkerRecoveryPolicy): BusRetryPolicy {
  return { baseMs: policy.busRetryBaseMs, maxMs: policy.busRetryMaxMs }
}

export const DEFAULT_BUS_RETRY_POLICY: BusRetryPolicy = Object.freeze(busRetryPolicyFrom(DEFAULT_WORKER_RECOVERY_POLICY))

/**
 * Delay before retry number `attempt` (1 = first retry). The window doubles from the base and
 * stops at the cap (shared worker backoff). The delay is drawn uniformly from [base, window], so
 * the first retry waits exactly the base and concurrent restarts spread out after that.
 */
export function busRetryDelayMs(attempt: number, policy: BusRetryPolicy, random: () => number = Math.random): number {
  const window = workerRecoveryBackoffMs(attempt, policy.baseMs, policy.maxMs)
  const r = Math.min(1, Math.max(0, random()))
  return Math.round(policy.baseMs + r * (window - policy.baseMs))
}

export type PolicyReader = () => Promise<WorkerRecoveryPolicyRead | null>

/** The last good full recovery policy of a process, refreshed from the plane on demand. */
export type RecoveryPolicySource = {
  /** Read the plane once (bounded by the last good probe timeout) and return the last good policy. */
  refresh(): Promise<WorkerRecoveryPolicy>
  /** The last good policy, without a read. The defaults until the first good read. */
  current(): WorkerRecoveryPolicy
}

/** Longest fault text in a policy log line. A display bound, not an operational limit. */
const POLICY_CAUSE_MAX_CHARS = 200

type ReadOutcome = { read: WorkerRecoveryPolicyRead } | { failure: string }

async function boundedRead(read: PolicyReader, timeoutMs: number): Promise<ReadOutcome> {
  let timer: ReturnType<typeof setTimeout> | undefined
  const timeout = new Promise<ReadOutcome>((resolve) => {
    timer = setTimeout(() => resolve({ failure: `read_timeout timeout_ms=${timeoutMs}` }), timeoutMs)
  })
  const attempt = read().then(
    (got): ReadOutcome => (got ? { read: got } : { failure: 'plane_unavailable' }),
    (err): ReadOutcome => ({ failure: `read_failed cause=${describeFault(err, POLICY_CAUSE_MAX_CHARS)}` }),
  )
  try {
    return await Promise.race([attempt, timeout])
  } finally {
    clearTimeout(timer)
  }
}

function policyLine(read: WorkerRecoveryPolicyRead, policy: WorkerRecoveryPolicy): string {
  return `recovery_policy source=${read.source} revision=${read.revision ?? 'none'}`
    + ` bus_retry_base_ms=${policy.busRetryBaseMs} bus_retry_max_ms=${policy.busRetryMaxMs}`
    + ` probe_timeout_ms=${policy.probeTimeoutMs}`
}

/**
 * Keep the last good full recovery policy. Every `refresh()` reads the plane with the last good
 * `probeTimeoutMs` as its bound. A failed, null (plane unreadable) or hung read keeps the last good
 * policy; a refused plane value keeps the last good value of that field. Each such case is logged
 * with its cause; a line is not repeated while it stays the same. `read` null = this process has
 * no plane: the defaults apply, and that is logged once.
 */
export function lastGoodRecoveryPolicy(read: PolicyReader | null, log: (line: string) => void): RecoveryPolicySource {
  let last: WorkerRecoveryPolicy = DEFAULT_WORKER_RECOVERY_POLICY
  let lastLine = ''
  const say = (line: string): void => {
    if (line === lastLine) return
    lastLine = line
    log(line)
  }
  return {
    current: () => last,
    async refresh() {
      if (!read) {
        say('recovery_policy source=none cause=no_plane_reader kept=defaults')
        return last
      }
      const outcome = await boundedRead(read, last.probeTimeoutMs)
      if ('failure' in outcome) {
        say(`recovery_policy_unavailable ${outcome.failure} kept=last_good`)
        return last
      }
      const { policy, kept } = keepLastGoodForRejected(outcome.read, last)
      last = policy
      say(kept.length ? `${policyLine(outcome.read, policy)} rejected=${kept.join(',')} kept=last_good` : policyLine(outcome.read, policy))
      return last
    },
  }
}

/** The bus retry bounds of a recovery policy source, read again on every call. */
export function busRetryPolicyOf(source: RecoveryPolicySource): () => Promise<BusRetryPolicy> {
  return async () => busRetryPolicyFrom(await source.refresh())
}

export type BusRetryDeps = {
  /** Read on every retry, so a plane change applies to the next delay without a restart. */
  policy: () => Promise<BusRetryPolicy>
  log: (line: string) => void
  sleep?: (ms: number) => Promise<void>
  random?: () => number
  /** True once shutdown started: the step stops retrying and rethrows. */
  stopped?: () => boolean
  /** Longest fault text in a log line. */
  causeMaxChars: number
}

/**
 * Run `step` until it succeeds. A bus fault waits and retries; a fatal fault, or a fault after
 * shutdown started, is rethrown at once.
 */
export async function retryBusStep<T>(label: string, step: () => Promise<T>, deps: BusRetryDeps): Promise<T> {
  const sleep = deps.sleep ?? ((ms: number) => Bun.sleep(ms))
  for (let attempt = 1; ; attempt++) {
    try {
      const out = await step()
      if (attempt > 1) deps.log(`bus_step_recovered step=${label} attempts=${attempt}`)
      return out
    } catch (err) {
      if (classifyBusFault(err) === 'fatal' || deps.stopped?.()) throw err
      const delay = busRetryDelayMs(attempt, await deps.policy(), deps.random)
      deps.log(`bus_step_retry step=${label} attempt=${attempt} delay_ms=${delay} cause=${describeFault(err, deps.causeMaxChars)}`)
      await sleep(delay)
    }
  }
}
