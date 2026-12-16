import { describe, expect, test } from 'bun:test'
import { readFileSync } from 'node:fs'
import { accumulateRealtimeOutput, appendRealtimeText, createRealtimeOutputBuffer, parseRealtimeOutputLimit, REALTIME_OUTPUT_BYTES_CEILING, DEFAULT_REALTIME_OUTPUT_BYTES } from '../src/realtime/realtime_output_buffer.ts'
import { utf8ByteLength } from '../src/transport/output_transport.ts'

describe('bounded realtime accumulation', () => {
  test('limits validate integers and enforce the hard ceiling', () => {
    for (const value of [0, -1, NaN, Infinity, '1e6', '1.5', REALTIME_OUTPUT_BYTES_CEILING + 1]) expect(parseRealtimeOutputLimit(value)).toBe(DEFAULT_REALTIME_OUTPUT_BYTES)
    expect(parseRealtimeOutputLimit(REALTIME_OUTPUT_BYTES_CEILING)).toBe(REALTIME_OUTPUT_BYTES_CEILING)
  })
  test('exact UTF8 boundary retains all output; overflow latches without memory growth', () => {
    const buffer = createRealtimeOutputBuffer()
    appendRealtimeText(buffer, '中🙂', 7)
    expect(buffer.text).toBe('中🙂'); expect(buffer.outputBytes).toBe(7); expect(buffer.overflow).toBe(false)
    appendRealtimeText(buffer, '中', 7)
    for (let i = 0; i < 100; i++) appendRealtimeText(buffer, '🙂'.repeat(100), 7)
    expect(buffer.text).toBe('中🙂'); expect(buffer.outputBytes).toBe(7); expect(buffer.overflow).toBe(true)
    expect(buffer.originalBytes).toBe(7 + 3 + 40000)
  })
  test('a surrogate pair split across deltas uses its exact joined UTF8 width', () => {
    const buffer = createRealtimeOutputBuffer()
    appendRealtimeText(buffer, '\ud83d', 4)
    appendRealtimeText(buffer, '\ude42', 4)
    expect(buffer.text).toBe('🙂'); expect(buffer.outputBytes).toBe(4)
    expect(buffer.originalBytes).toBe(4); expect(buffer.overflow).toBe(false)
  })
  test('partial multibyte boundary preserves a valid prefix', () => {
    const buffer = createRealtimeOutputBuffer(); appendRealtimeText(buffer, '中🙂中', 8)
    expect(buffer.text).toBe('中🙂'); expect(utf8ByteLength(buffer.text)).toBe(7); expect(buffer.overflow).toBe(true)
  })
  test('both gateway paths respect the cap and delta deduplication', () => {
    const delta = createRealtimeOutputBuffer()
    accumulateRealtimeOutput(delta, { event: 'agent_text_delta', item_id: 'i1', text: '中🙂' }, 7)
    accumulateRealtimeOutput(delta, { event: 'item_completed', item_id: 'i1', text: '中🙂' }, 7)
    expect(delta.originalBytes).toBe(7); expect(delta.overflow).toBe(false)
    accumulateRealtimeOutput(delta, { event: 'item_completed', item_id: 'i2', text: 'extra' }, 7)
    expect(delta.overflow).toBe(true); expect(delta.outputBytes).toBe(7)
    const item = createRealtimeOutputBuffer()
    accumulateRealtimeOutput(item, { event: 'item_completed', item_id: 'i1', text: '🙂'.repeat(1000) }, 7)
    expect(item.outputBytes).toBe(4); expect(item.originalBytes).toBe(4000); expect(item.overflow).toBe(true)
  })
  test('deduplication IDs cannot grow beyond their count or byte caps', () => {
    const buffer = createRealtimeOutputBuffer()
    for (let i = 0; i < 10000; i++) accumulateRealtimeOutput(buffer, { event: 'agent_text_delta', item_id: String(i), text: '' }, 10)
    expect(buffer.deltaItems.size).toBe(4096); expect(buffer.overflow).toBe(true)
    const largeId = createRealtimeOutputBuffer()
    accumulateRealtimeOutput(largeId, { event: 'agent_text_delta', item_id: 'x'.repeat(1025), text: '' }, 10)
    expect(largeId.deltaItems.size).toBe(0); expect(largeId.overflow).toBe(true)
  })
  test('gateway uses the bounded accumulator for both paths', () => {
    const source = readFileSync(new URL('../codex_gateway.ts', import.meta.url), 'utf8')
    const handler = source.slice(source.indexOf('function configureRealtimeEvents()'), source.indexOf('function pendingRealtimePendingFor'))
    expect(handler).toContain('accumulateRealtimeOutput(pending, ev)')
    expect(handler).not.toContain('pending.text +=')
    expect(handler).toContain('overflow: pending.overflow, originalBytes: pending.originalBytes')
  })
})
