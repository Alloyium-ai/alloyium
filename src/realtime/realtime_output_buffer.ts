import { utf8ByteLength } from '../transport/output_transport.ts'

export const DEFAULT_REALTIME_OUTPUT_BYTES = 1024 * 1024
export const REALTIME_OUTPUT_BYTES_CEILING = 16 * 1024 * 1024
export function parseRealtimeOutputLimit(value: unknown): number {
  const text = String(value ?? '')
  const limit = /^[1-9][0-9]*$/.test(text) ? Number(text) : NaN
  return Number.isSafeInteger(limit) && limit <= REALTIME_OUTPUT_BYTES_CEILING ? limit : DEFAULT_REALTIME_OUTPUT_BYTES
}
export const REALTIME_OUTPUT_BYTES = parseRealtimeOutputLimit(process.env.CODEX_REALTIME_MAX_OUTPUT_BYTES)
export type RealtimeOutputBuffer = {
  text: string; outputBytes: number; originalBytes: number; overflow: boolean; deltaItems: Set<string>; lastObservedUnit?: number
}
export function createRealtimeOutputBuffer(): RealtimeOutputBuffer {
  return { text: '', outputBytes: 0, originalBytes: 0, overflow: false, deltaItems: new Set() }
}
// Bun's byteLength undercounts lone UTF16 surrogates. Count codepoints without
// allocating an encoded copy of an oversized event.
export function realtimeUtf8Bytes(text: string): number {
  if (!/[\ud800-\udfff]/.test(text)) return utf8ByteLength(text)
  let bytes = 0
  for (const character of text) {
    const cp = character.codePointAt(0)!
    bytes += cp <= 0x7f ? 1 : cp <= 0x7ff ? 2 : cp <= 0xffff ? 3 : 4
  }
  return bytes
}
export function hasUnpairedSurrogate(text: string): boolean {
  for (const character of text) {
    const cp = character.codePointAt(0)!
    if (cp >= 0xd800 && cp <= 0xdfff) return true
  }
  return false
}
export function appendRealtimeText(buffer: RealtimeOutputBuffer, text: string, limit = REALTIME_OUTPUT_BYTES): void {
  limit = parseRealtimeOutputLimit(limit)
  const incoming = realtimeUtf8Bytes(text)
  const first = text.charCodeAt(0)
  const startsLow = first >= 0xdc00 && first <= 0xdfff
  const previousHigh = buffer.lastObservedUnit != null && buffer.lastObservedUnit >= 0xd800 && buffer.lastObservedUnit <= 0xdbff
  buffer.originalBytes = Math.min(Number.MAX_SAFE_INTEGER, buffer.originalBytes + incoming - (startsLow && previousHigh ? 2 : 0))
  if (text.length) buffer.lastObservedUnit = text.charCodeAt(text.length - 1)
  if (buffer.overflow) return
  const last = buffer.text.charCodeAt(buffer.text.length - 1)
  let joinedHigh = ''
  if (startsLow && last >= 0xd800 && last <= 0xdbff) {
    joinedHigh = buffer.text.slice(-1)
    buffer.text = buffer.text.slice(0, -1)
    buffer.outputBytes -= 3
  }
  const retainedIncoming = incoming + (joinedHigh ? 1 : 0)
  const remaining = Math.max(0, limit - buffer.outputBytes)
  // Slice before encoding: an oversized event must not allocate a full-size
  // UTF8 Buffer while fitting its small retained prefix. Avoid a split pair.
  let prefix = joinedHigh + text.slice(0, Math.max(0, remaining - joinedHigh.length))
  if (prefix.length < text.length + joinedHigh.length && /[\uD800-\uDBFF]$/.test(prefix)) prefix = prefix.slice(0, -1)
  // Copy before measuring: join split surrogate pairs and release any giant
  // event backing string while encoding only this bounded prefix.
  prefix = Buffer.from(prefix, 'utf16le').toString('utf16le')
  let end = 0, emitted = 0
  for (const character of prefix) {
    const cp = character.codePointAt(0)!
    const width = cp <= 0x7f ? 1 : cp <= 0x7ff ? 2 : cp <= 0xffff ? 3 : 4
    if (emitted + width > remaining) break
    emitted += width
    end += character.length
  }
  buffer.text += prefix.slice(0, end)
  buffer.outputBytes += emitted
  if (retainedIncoming > remaining) buffer.overflow = true
}
// Bound both output and the delta-item deduplication set. A turn that crosses
// either bound cannot advertise complete output or write a claimcheck.
export function accumulateRealtimeOutput(buffer: RealtimeOutputBuffer, event: { event: string; text?: string; item_id?: string }, limit = REALTIME_OUTPUT_BYTES): void {
  if (typeof event.text !== 'string') return
  if (event.event === 'agent_text_delta') {
    if (event.item_id && !buffer.overflow && !buffer.deltaItems.has(event.item_id)) {
      if (buffer.deltaItems.size >= 4096 || utf8ByteLength(event.item_id) > 1024) buffer.overflow = true
      else buffer.deltaItems.add(event.item_id)
    }
    appendRealtimeText(buffer, event.text, limit)
  } else if (event.event === 'item_completed' && event.text && !buffer.overflow) {
    if (event.item_id ? !buffer.deltaItems.has(event.item_id) : buffer.deltaItems.size === 0 && !buffer.text) appendRealtimeText(buffer, event.text, limit)
  }
}
