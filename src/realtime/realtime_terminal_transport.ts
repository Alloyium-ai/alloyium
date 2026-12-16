import { realtimeBlobRedis } from './realtime_blob_store.ts'
import { parseRealtimeOutputLimit, REALTIME_OUTPUT_BYTES, realtimeUtf8Bytes, hasUnpairedSurrogate } from './realtime_output_buffer.ts'

// Realtime terminals share the bus byte cap and the reserved terminal sender.
import { canSendTooLargeFallback } from '../transport/critical_reply_delivery.ts'
import { delBlob, fitTruncate, planReply, putBlob, sentOk, sendError, utf8ByteLength, type BlobRedis, type BlobRef, type WrapFn } from '../transport/output_transport.ts'

export type RealtimeTerminal = {
  schema: string
  session_id: string
  thread_id?: string
  turn_id?: string
  status: string
  /** Why the gateway ended the turn without its own terminal notification (for example `session_replaced`). */
  reason?: string
  seq: number
}
type Outcome = 'completed' | 'failed' | 'cancelled'
type BuiltTerminal = { body: unknown; ref: BlobRef | null; outcome: Outcome }
const bytes = (body: unknown) => utf8ByteLength(JSON.stringify(body))
export const DEFAULT_REALTIME_DELIVERY_MS = 45_000
export function parseRealtimeDeliveryDeadline(value: unknown): number {
  const text = String(value ?? '')
  const ms = /^[1-9][0-9]*$/.test(text) ? Number(text) : NaN
  return Number.isSafeInteger(ms) && ms >= 10 && ms <= 120_000 ? ms : DEFAULT_REALTIME_DELIVERY_MS
}
export const REALTIME_DELIVERY_MS = parseRealtimeDeliveryDeadline(process.env.CODEX_REALTIME_DELIVERY_TIMEOUT_MS)
const failedMetadata = (metadata: RealtimeTerminal) => ({ ...metadata, schema: 'codex.turn.failed.v1', status: 'failed' })

function boundedFailure(metadata: RealtimeTerminal, cap: number, error: string, originalBytes: number, extra: Record<string, unknown> = {}): unknown {
  const body = { ...failedMetadata(metadata), error, truncated: true, original_bytes: originalBytes, emitted_bytes: 0, ...extra }
  if (bytes(body) > cap) throw new Error('realtime_terminal_metadata_exceeds_cap')
  return body
}

export async function buildRealtimeTerminal(
  metadata: RealtimeTerminal, text: string, outcome: Outcome, cap: number, redis: () => BlobRedis, preserveEmptyOutput = false, options: { overflow?: boolean; originalBytes?: number; maxOutputBytes?: number } = {},
): Promise<BuiltTerminal> {
  const maxOutputBytes = parseRealtimeOutputLimit(options.maxOutputBytes ?? REALTIME_OUTPUT_BYTES)
  if (hasUnpairedSurrogate(text)) return { body: boundedFailure(metadata, cap, 'realtime_output_invalid_unicode', realtimeUtf8Bytes(text)), ref: null, outcome: 'failed' }
  if (options.overflow || realtimeUtf8Bytes(text) > maxOutputBytes) {
    const body = boundedFailure(metadata, cap, 'realtime_output_too_large', Math.max(realtimeUtf8Bytes(text), options.originalBytes ?? 0), { output_limit_bytes: maxOutputBytes, original_bytes_minimum: options.overflow === true })
    return { body, ref: null, outcome: 'failed' }
  }
  const wrap: WrapFn = (output, extra) => ({ ...metadata, ...(output || preserveEmptyOutput ? { output } : {}), ...extra })
  const plan = planReply(text, cap, wrap)
  if (plan.kind === 'inline') return { body: wrap(text), ref: null, outcome }
  let transportError = 'output_transport_truncated'
  if (plan.kind === 'claimcheck') {
    let ref: BlobRef | null = null
    try {
      ref = await putBlob(redis(), { text })
      const body = wrap(plan.preview, { output_preview: true, ...ref, truncated: false })
      if (bytes(body) > cap) throw new Error('realtime_terminal_reference_exceeds_cap')
      return { body, ref, outcome }
    } catch (error) {
      if (error instanceof Error && error.message === 'realtime_output_storage_quota') transportError = 'output_transport_storage_quota'
      if (ref) await delBlob(redis(), ref.result_ref)
    }
  }
  // Output loss must not advertise successful, lossless completion. Size the
  // failed envelope, including its error and truncation fields, from scratch.
  const failWrap: WrapFn = (output, extra) => ({ ...failedMetadata(metadata), error: transportError, ...(output ? { output } : {}), ...extra })
  const truncated = fitTruncate(text, cap, failWrap)
  const body = failWrap(truncated.output, { truncated: true, original_bytes: truncated.original_bytes, emitted_bytes: truncated.emitted_bytes })
  if (bytes(body) > cap) throw new Error('realtime_terminal_metadata_exceeds_cap')
  return { body, ref: null, outcome: 'failed' }
}

export async function deliverRealtimeTerminal(args: {
  metadata: RealtimeTerminal; text: string; outcome: Outcome; cap: number; to: string; corr: string; jobId?: string; preserveEmptyOutput?: boolean
  redis: () => BlobRedis; owner?: string; overflow?: boolean; originalBytes?: number; maxOutputBytes?: number; deadlineMs?: number
  sendTerminal: (to: string, body: unknown, corr: string, signal: AbortSignal) => Promise<unknown>
  finish: (jobId: string, outcome: Outcome, delivered: boolean) => Promise<unknown>
  log: (message: string) => void
}): Promise<void> {
  const controller = new AbortController()
  const checkDeadline = () => { if (controller.signal.aborted) throw new Error('terminal_delivery_timeout') }
  let timer: ReturnType<typeof setTimeout> | undefined
  const timeout = new Promise<never>((_, reject) => {
    timer = setTimeout(() => { controller.abort(); reject(new Error('terminal_delivery_timeout')) }, parseRealtimeDeliveryDeadline(args.deadlineMs ?? REALTIME_DELIVERY_MS))
  })
  // Lazily construct the quota wrapper: inline/overflow terminals need no Redis.
  let store: BlobRedis | undefined
  const redis = () => store ??= realtimeBlobRedis(args.redis(), args.owner ?? args.metadata.session_id, args.maxOutputBytes)
  let outcome: Outcome = 'failed'
  let delivered = false
  try {
    const operation = async () => {
      const built = await buildRealtimeTerminal(args.metadata, args.text, args.outcome, args.cap, redis, args.preserveEmptyOutput, args)
      if (controller.signal.aborted) {
        if (built.ref) await delBlob(redis(), built.ref.result_ref)
        checkDeadline()
      }
      if (built.outcome !== args.outcome) args.log('REALTIME-OUTPUT-LOSS bounded failure')
      let result = await args.sendTerminal(args.to, built.body, args.corr, controller.signal)
      checkDeadline()
      let resultOutcome = built.outcome
      // Only an explicit rejection permits replacement and blob deletion.
      // A timeout retains ambiguous refs and aborts the shared retry loop.
      if (canSendTooLargeFallback(result)) {
        if (built.ref) await delBlob(redis(), built.ref.result_ref)
        checkDeadline()
        resultOutcome = 'failed'
        const fallback = boundedFailure(args.metadata, args.cap, 'reply_too_large', utf8ByteLength(args.text))
        result = await args.sendTerminal(args.to, fallback, args.corr, controller.signal)
        checkDeadline()
      }
      if (!sentOk(result)) args.log(`REALTIME-SEND-FAIL error=${sendError(result)}`)
      return { outcome: resultOutcome, delivered: sentOk(result) }
    }
    ;({ outcome, delivered } = await Promise.race([operation(), timeout]))
  } catch (error) {
    args.log(`REALTIME-SEND-FAIL error=${String(error)}`)
  } finally {
    clearTimeout(timer)
    controller.abort()
    if (args.jobId) await args.finish(args.jobId, outcome, delivered)
  }
}
