import type { TunnelShimCapsule } from '../../src/companion/tunnel_shim_config.ts'

type Event = Record<string, any>
const READ_TOOLS = ['a2a_peers', 'a2a_peer_detail', 'a2a_peer_capabilities']
export const FIXTURE_CAPTURE_WRITE_ERROR = 'fixture_capture_write_failed'
type CaptureKind = 'dispatch' | 'policy'
/** Protocol schema id of the private capsule that the stdio bridge writes for the Rust shim (an invariant, not a setting). */
const CAPSULE_SCHEMA: TunnelShimCapsule['schema'] = 'alloyium.mcp.tunnel.shim-capsule.v1'
/** Fixed JSON-RPC error message of the Rust shim when its capsule is revoked or invalid (a2a-shim/src/tunnel_app.rs). */
export const SHIM_CONFIG_UNAVAILABLE = 'tunnel_config_unavailable'

/**
 * Read the revision that the stdio bridge applied for the Rust shim.
 *
 * @param raw Text of the private capsule file.
 * @param nowMs Current time in epoch milliseconds.
 * @returns The capsule revision when the Rust shim can use the capsule now. Null for a revoked, expired or
 *   malformed capsule: the Rust shim then answers each call with `tunnel_config_unavailable`.
 */
export function fixtureAppliedRevision(raw: string, nowMs: number): number | null {
  let capsule: any
  try { capsule = JSON.parse(raw) } catch { return null }
  if (capsule === null || typeof capsule !== 'object' || Array.isArray(capsule) || Object.hasOwn(capsule, 'revoked')
    || capsule.schema !== CAPSULE_SCHEMA || !Number.isSafeInteger(capsule.revision) || capsule.revision < 1
    || !Number.isSafeInteger(capsule.valid_until_ms) || capsule.valid_until_ms <= nowMs) return null
  return capsule.revision
}

/** True when the Rust shim refused the call itself, so the call did not reach the core. */
export function isShimConfigRefusal(reply: any): boolean {
  return reply?.result === undefined && reply?.error?.message === SHIM_CONFIG_UNAVAILABLE
}

/** True when the core received the call and refused it with an MCP tool error. */
export function isCoreToolRefusal(reply: any): boolean {
  return reply?.error === undefined && reply?.result?.isError === true
}

function validDispatchEvent(event: any): boolean {
  return event !== null && typeof event === 'object' && !Array.isArray(event)
    && Object.keys(event).length === 1 && typeof event.tool === 'string' && /^[a-z][a-z0-9_]{0,127}$/.test(event.tool)
}

function validPolicyEvent(event: any): boolean {
  return event !== null && typeof event === 'object' && !Array.isArray(event)
    && Object.keys(event).every(key => ['revision', 'snapshot_sha256', 'tools', 'outcome', 'error'].includes(key))
    && Number.isSafeInteger(event.revision) && event.revision > 0
    && typeof event.snapshot_sha256 === 'string' && /^[a-f0-9]{64}$/.test(event.snapshot_sha256)
    && Array.isArray(event.tools) && event.tools.every((tool: any) => typeof tool === 'string' && /^[a-z][a-z0-9_]{0,127}$/.test(tool))
    && (event.outcome === 'accepted' && !Object.hasOwn(event, 'error')
      || event.outcome === 'refused' && typeof event.error === 'string' && /^[a-z_]{1,128}$/.test(event.error))
}

/** Read and validate complete capture records. A failed capture is never an empty observation. */
export async function readFixtureCapture(read: () => Promise<string>, kind: CaptureKind): Promise<Event[]> {
  let text: string
  try { text = await read() } catch { throw new Error('fixture_capture_read_failed') }
  if (text === '') return []
  if (!text.endsWith('\n')) throw new Error('fixture_capture_parse_failed')
  let events: Event[]
  try { events = text.slice(0, -1).split('\n').map(line => JSON.parse(line)) }
  catch { throw new Error('fixture_capture_parse_failed') }
  const valid = kind === 'dispatch' ? validDispatchEvent : validPolicyEvent
  if (!events.every(valid)) throw new Error('fixture_capture_record_invalid')
  return events
}

function boundedText(value: unknown): string | undefined {
  if (typeof value !== 'string') return undefined
  return value.slice(0, 1024)
    .replace(/-----BEGIN [^-]*PRIVATE KEY-----[\s\S]*/g, '[redacted]')
    .replace(/\b(?:Bearer|Basic)\s+\S+/gi, '[redacted]')
    .replace(/(?:"?(?:seed|key_b64|private_key|password|credential|token|access_token|refresh_token|signature)"?\s*[:=]\s*)[^,}\n]+/gi, '[redacted]')
    .replace(/[A-Za-z0-9+/_=-]{40,}/g, '[opaque]')
}

/** Preserve the reply form without copying unrelated or private response fields. */
export function fixtureReplyFrame(reply: any): Event {
  return {
    jsonrpc: reply?.jsonrpc,
    id: reply?.id,
    ...(reply?.error ? { error: { code: reply.error.code, message: boundedText(reply.error.message) } } : {}),
    ...(reply?.result ? { result: {
      ...(Object.hasOwn(reply.result, 'isError') ? { isError: reply.result.isError } : {}),
      content: Array.isArray(reply.result.content) ? reply.result.content.slice(0, 4).map((item: any) => ({
        type: item?.type, ...(item?.type === 'text' ? { text: boundedText(item.text) } : {}),
      })) : undefined,
    } } : {}),
  }
}

/** A zero count requires positive controls and the full unchanged prefix after the call. */
export function fixtureDispatchEvidence(before: Event[], after: Event[], writeFailed = false): Event {
  const recordsValid = Array.isArray(before) && Array.isArray(after)
    && before.every(validDispatchEvent) && after.every(validDispatchEvent)
  const intact = recordsValid && after.length >= before.length
    && before.every((event, index) => event.tool === after[index].tool)
  const count = (events: Event[], tool: string) => Array.isArray(events) ? events.filter(event => event?.tool === tool).length : 0
  return {
    positive_reads: READ_TOOLS.map(tool => ({ tool, calls: count(before, tool) })),
    probe_live: !writeFailed && intact && READ_TOOLS.every(tool => count(before, tool) > 0),
    capture_integrity: intact,
    write_failed: writeFailed,
    send_before: count(before, 'a2a_send'),
    send_after: count(after, 'a2a_send'),
    send_dispatch_delta: intact ? count(after, 'a2a_send') - count(before, 'a2a_send') : null,
  }
}

/** Keep only verified public pointer fields and bounded policy validation events. */
export function fixturePolicyEvidence(pointer: any, events: Event[]): Event {
  return {
    verified_pointer: pointer ? {
      revision: pointer.revision, parent_revision: pointer.parent_revision, snapshot_sha256: pointer.snapshot_sha256,
    } : null,
    guard_events: events.slice(-12).map(event => ({
      revision: event.revision, snapshot_sha256: event.snapshot_sha256,
      outcome: event.outcome, error: event.error,
      tools: Array.isArray(event.tools) ? event.tools.slice(0, 8) : [],
    })),
  }
}
