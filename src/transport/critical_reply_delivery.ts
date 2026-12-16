import { sendError, sentOk } from './output_transport.ts'

export type CriticalReplyDelivery = { response: unknown; attempts: number; error: string; threw: boolean }
export type CriticalReplyRetryOptions = {
  maxAttempts?: number
  delayMs?: number
  sleep?: (ms: number) => Promise<void>
  signal?: AbortSignal
}

export const ON_PATH_REPLY_RETRY = Object.freeze({ maxAttempts: 3, delayMs: 500 })
export const TERMINAL_REPLY_RETRY = Object.freeze({ maxAttempts: 16, delayMs: 2000 })

/**
 * Longest time a terminal reply can spend in TERMINAL_REPLY_RETRY: every attempt runs to its publish
 * timeout, then waits the retry delay. A job budget must cover this, or the budget could expire while
 * the job is only delivering its result.
 */
export function terminalReplyWindowMs(pubTimeoutMs: number, retry: { maxAttempts: number; delayMs: number } = TERMINAL_REPLY_RETRY): number {
  return retry.maxAttempts * (Math.max(0, pubTimeoutMs) + retry.delayMs)
}

/** A size fallback is safe only when the bus confirms it rejected the original body. */
export function canSendTooLargeFallback(response: unknown): boolean {
  return !sentOk(response) && sendError(response) === 'body_too_large'
}

/** Keep a thrown send distinct from an unparseable tool response at call sites. */
export function criticalReplyResult(delivery: CriticalReplyDelivery): unknown {
  if (!delivery.threw) return delivery.response
  return { isError: true, content: [{ type: 'text', text: JSON.stringify({
    ok: false, error: 'send_exception', detail: delivery.error,
  }) }] }
}

export async function deliverCriticalReply(
  send: () => Promise<unknown>,
  options: CriticalReplyRetryOptions = TERMINAL_REPLY_RETRY,
): Promise<CriticalReplyDelivery & { result: unknown }> {
  const delivery = await sendCriticalReplyWithRetry(send, options)
  return { ...delivery, result: criticalReplyResult(delivery) }
}

/** Keep the original exception available to an outer admission or launch catch. */
export async function sendCriticalReplyOrThrow(
  send: () => Promise<unknown>,
  options: CriticalReplyRetryOptions = ON_PATH_REPLY_RETRY,
  onAttempts?: (attempts: number) => void,
): Promise<unknown> {
  const delivery = await sendCriticalReplyWithRetry(send, options)
  if (delivery.attempts > 1) onAttempts?.(delivery.attempts)
  if (delivery.threw) throw new Error(delivery.error)
  return delivery.response
}

/** Retry only explicit rate rejections. A publish failure can be ambiguous. */
export async function sendCriticalReplyWithRetry(
  send: () => Promise<unknown>,
  options: CriticalReplyRetryOptions = {},
): Promise<CriticalReplyDelivery> {
  const requestedAttempts = options.maxAttempts ?? TERMINAL_REPLY_RETRY.maxAttempts
  const requestedDelay = options.delayMs ?? TERMINAL_REPLY_RETRY.delayMs
  const maxAttempts = Number.isFinite(requestedAttempts) ? Math.max(1, Math.floor(requestedAttempts)) : TERMINAL_REPLY_RETRY.maxAttempts
  const delayMs = Number.isFinite(requestedDelay) ? Math.max(0, Math.floor(requestedDelay)) : TERMINAL_REPLY_RETRY.delayMs
  const sleep = options.sleep ?? Bun.sleep
  for (let attempt = 1; attempt <= maxAttempts; attempt++) {
    if (options.signal?.aborted) return { response: null, attempts: attempt - 1, error: 'terminal_delivery_timeout', threw: true }
    let response: unknown
    try {
      response = await send()
    } catch (error) {
      return { response: null, attempts: attempt, error: error instanceof Error ? error.message : String(error), threw: true }
    }
    if (options.signal?.aborted) return { response: null, attempts: attempt, error: 'terminal_delivery_timeout', threw: true }
    if (sentOk(response)) return { response, attempts: attempt, error: '', threw: false }
    const error = sendError(response)
    if (error !== 'rate_limited' || attempt === maxAttempts) return { response, attempts: attempt, error, threw: false }
    await sleep(delayMs)
  }
  throw new Error('critical_reply_retry_invariant_broken')
}
