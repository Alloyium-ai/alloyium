/**
 * Keep a short-lived Bun process alive while promise-only work is pending, for a bounded time.
 *
 * Bun 1.3.14 can drain the event loop while a `crypto.subtle` sign or verify is
 * pending, when nothing else holds a loop reference: the SQL pool socket is idle, no Redis command
 * is in flight and the entry point calls `main().catch(...)` (a pending top-level `await` holds
 * the loop; a plain promise chain does not). The process then exits with code 0 before the promise
 * settles, and its remaining work and output are lost. Measured under CPU load:
 * `runtime_config_projector.ts --once` exited 0 with no output, and its last step was the
 * projection signature; the `runtime-config codex-budget bootstrap` CLI exited the same way.
 *
 * The hold is bounded. One referenced timer holds the loop and is also the deadline. When the work
 * has not settled by the deadline, the hold rejects with `EventLoopHoldTimeoutError`
 * (`event_loop_hold_timeout:<operation>`). The timer has then fired, so nothing is left to keep the
 * process alive, and an operation that never settles cannot hang the process. The caller's error
 * path handles the rejection: the projector records `projection_failed` and `--once` exits 1, the
 * credential mint script exits 1, and the projection verifier returns false, as for any failed check.
 */

/**
 * The largest delay that a timer accepts: a signed 32-bit millisecond count. This is a runtime
 * limit, not a setting. It is the upper bound of a valid hold deadline.
 */
export const LONGEST_TIMER_DELAY_MS = 2 ** 31 - 1

/**
 * Default deadline for one Ed25519 `crypto.subtle` sign or verify. A deployment sets its own value
 * with the `RUNTIME_CONFIG_CRYPTO_HOLD_TIMEOUT_MS` bootstrap setting (see
 * `runtimeConfigCryptoHoldTimeoutMs` in runtime_config_trust.ts); this value applies when the
 * setting is unset. It detects an operation that never settles; it is not a speed limit.
 *
 * Measured on nodea (CI bun image, 64 KiB payload, projection signer and verifier, 2 CPUs shared
 * with 4 busy loops, 3 such containers at once, 19,200 operations): sign median 0.32 ms, first sign
 * in a fresh process median 1.7 ms, worst single operation 67.5 ms (CPU quota throttling). Idle:
 * worst 2.2 ms. The default is about 15 times the worst loaded operation and about 3 orders above
 * the medians.
 *
 * The default sits inside every caller budget that the repository ships. A caller with its own deadline
 * races the operation and stops waiting at that deadline; the hold never delays it.
 *   - Projector: claim lease 60000 ms (RUNTIME_CONFIG_PROJECTOR_LEASE_MS default). One run does at
 *     most 5 operations (2 signs, then on the rebuild path 1 verify and 2 signs): 5000 ms.
 *   - Projection reads with a transport deadline: readTimeoutMs 5000 ms
 *     (deploy/runtime-config-transport.dev.json). One read does at most 3 verifies (pointer,
 *     snapshot, source observation): 3000 ms.
 *   - Taskboard policy reads: requestTimeoutMs 8000 ms and deadlineMs 30000 ms
 *     (deploy/taskboard-read-policy.dev.json), around the 5000 ms read above.
 *   - Source observer: its own read_timeout_ms cycle abort (at most 10000 ms by schema).
 *   - runtime-config CLI, credential mint script, gateway --check-budget-config: no timeout of
 *     their own. The configured deadline is then the bound: the operation rejects and the process
 *     exits 1.
 */
/**
 * Smallest accepted `RUNTIME_CONFIG_CRYPTO_HOLD_TIMEOUT_MS` value. A deadline below the slowest
 * healthy operation would time out valid work: the projector would record a failure, the mint
 * script would exit 1 without a credential and a verifier would deny a valid signature. The
 * measured worst loaded operation is 67.5 ms (above). The minimum is 4 times that, 270 ms, rounded
 * up to the next 100 ms: 300 ms. The factor 4 allows four CPU quota stalls of the measured size
 * (about 60 ms each) inside one operation, or a host about twice as slow as nodea under twice its
 * measured load. A value below it is refused at start, never clamped.
 */
export const MINIMUM_CRYPTO_HOLD_TIMEOUT_MS = 300

export const DEFAULT_CRYPTO_HOLD_TIMEOUT_MS = 1_000

/**
 * Largest accepted `RUNTIME_CONFIG_CRYPTO_HOLD_TIMEOUT_MS` value. It keeps the hold inside every
 * caller budget in the table above, at the smallest per-operation share: a projection read with a
 * 5000 ms transport deadline does at most 3 verifies, so one verify may use at most
 * floor(5000 / 3) = 1666 ms. The other shares are larger: the projector lease gives 60000 / 5 =
 * 12000 ms, and the taskboard request timeout (8000 ms) wraps the same 5000 ms read. The CLI and
 * the mint script have no budget of their own, so this limit is also their longest possible wait
 * for one stalled operation. A value above it is refused at start, never clamped.
 */
export const MAXIMUM_CRYPTO_HOLD_TIMEOUT_MS = 1_666

/** A held operation did not settle before its deadline. */
export class EventLoopHoldTimeoutError extends Error {
  readonly code = 'event_loop_hold_timeout'

  constructor(readonly operation: string, readonly deadlineMs: number) {
    super(`event_loop_hold_timeout:${operation}`)
    this.name = 'EventLoopHoldTimeoutError'
  }
}

/**
 * Refuse a deadline that a timer cannot represent.
 *
 * @param deadlineMs Whole milliseconds from 1 to `LONGEST_TIMER_DELAY_MS`.
 * @returns The same value.
 */
export function validateEventLoopHoldDeadline(deadlineMs: number): number {
  if (!Number.isInteger(deadlineMs) || deadlineMs < 1 || deadlineMs > LONGEST_TIMER_DELAY_MS) {
    throw new Error('event_loop_hold_deadline_invalid')
  }
  return deadlineMs
}

/**
 * Run `work` and hold a referenced timer until its promise settles or the deadline passes.
 *
 * @param operation Names the operation in the timeout error, for example `projection.sign`.
 * @param work Starts the pending operation. It runs inside the hold, so a synchronous throw also
 *   releases the timer.
 * @param deadlineMs Time allowed for `work`: the configured crypto hold deadline of the caller.
 * @returns The value of `work`. A rejection of `work` passes through unchanged. After the deadline
 *   the promise rejects with `EventLoopHoldTimeoutError`.
 */
export async function holdEventLoopWhile<T>(
  operation: string,
  work: () => PromiseLike<T>,
  deadlineMs: number,
): Promise<T> {
  validateEventLoopHoldDeadline(deadlineMs)
  let hold: ReturnType<typeof setTimeout> | undefined
  const deadline = new Promise<never>((_, reject) => {
    hold = setTimeout(() => reject(new EventLoopHoldTimeoutError(operation, deadlineMs)), deadlineMs)
  })
  try {
    return await Promise.race([work(), deadline])
  } finally {
    clearTimeout(hold)
  }
}
