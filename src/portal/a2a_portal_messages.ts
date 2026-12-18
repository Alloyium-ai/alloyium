import { isDeepStrictEqual } from 'node:util'
import { portalEventFromMessage, type PortalEventEnvelope } from './portal_events.ts'

export const ENCRYPTED_DIRECT_PLACEHOLDER = '[encrypted direct message]'

export type PortalMessage = {
  id: string
  channel: string
  kind: 'topic' | 'dm' | 'local'
  from: string
  to: string
  type: string
  thread?: string
  corr?: string
  ts: string
  body: string
  t: number
}

export type PortalMessageUpsert = 'inserted' | 'updated' | 'duplicate'

// The append-only archive can grow beyond the runtime string limit. Read a
// bounded tail and take an extra byte to detect a clean boundary.
export async function readPortalHistoryLines(file: Blob, maxBytes = 32 * 1024 * 1024): Promise<string[]> {
  const offset = Math.max(0, file.size - maxBytes)
  let text = await file.slice(offset > 0 ? offset - 1 : 0).text()
  if (offset > 0) {
    const boundary = text.indexOf('\n')
    if (boundary < 0) return []
    text = text.slice(boundary + 1)
  }
  return text.split('\n').filter(Boolean)
}

// A2AChannel invokes this only after signature verification and direct-message
// decryption. The passive wildcard tap is for visibility only.
export function portalMessageFromDirectInjection(
  content: string,
  attrs: Record<string, string>,
  portalAgentId: string,
  subjectPrefix: string,
): PortalMessage | null {
  const expectedSubject = `${subjectPrefix}agent.${portalAgentId}.inbox`
  if (attrs.feed !== 'a2a' || attrs.kind !== 'direct') return null
  if (attrs.subject !== expectedSubject || attrs.to !== portalAgentId) return null
  if (!attrs.id || !attrs.from || !attrs.type || !attrs.ts) return null
  return {
    id: attrs.id,
    channel: `@${portalAgentId}`,
    kind: 'dm',
    from: attrs.from,
    to: attrs.to,
    type: attrs.type,
    ...(attrs.thread ? { thread: attrs.thread } : {}),
    ...(attrs.corr ? { corr: attrs.corr } : {}),
    ts: attrs.ts,
    body: content,
    t: Date.parse(attrs.ts) || Date.now(),
  }
}

export function upsertPortalMessage(messages: PortalMessage[], incoming: PortalMessage, verified = false): PortalMessageUpsert {
  const index = messages.findIndex((message) => message.id === incoming.id)
  if (index < 0) {
    messages.push(incoming)
    return 'inserted'
  }
  const current = messages[index]
  if (verified && (current.body !== incoming.body || current.from !== incoming.from || current.to !== incoming.to
    || current.type !== incoming.type || current.corr !== incoming.corr || current.thread !== incoming.thread
    || current.ts !== incoming.ts)) {
    messages[index] = incoming
    return 'updated'
  }
  return 'duplicate'
}

// Only the locally verified callback writes this marker. A passive observation
// is built from an explicit field list, never by spreading a wire envelope.
export function verifiedDirectHistoryLine(message: PortalMessage): string {
  return JSON.stringify({ ...message, verifiedDirect: true })
}

// Replay affects the displayed conversation only. Historical messages must
// never satisfy a live reply watcher or authorize any action.
export function canRestoreDirectBody(
  previous: PortalMessage | undefined,
  incoming: PortalMessage,
  marker: unknown,
  portalAgentId: string,
  subject: string,
  readEvent: (key: string) => PortalEventEnvelope | null,
): boolean {
  if (!previous || previous.body !== ENCRYPTED_DIRECT_PLACEHOLDER ||
      incoming.body === ENCRYPTED_DIRECT_PLACEHOLDER || typeof incoming.body !== 'string' ||
      incoming.kind !== 'dm' || incoming.channel !== '@' + portalAgentId ||
      incoming.to !== portalAgentId || !incoming.from || !incoming.id || !incoming.ts || !incoming.type) return false
  for (const key of ['id', 'from', 'to', 'channel', 'kind', 'type', 'ts', 'corr', 'thread'] as const) {
    if ((previous[key] ?? null) !== (incoming[key] ?? null)) return false
  }
  if (marker !== undefined) return marker === true

  // Older journals carried no provenance. Require the corresponding verified
  // update in the local event database, including the exact, unredacted body.
  const expected = portalEventFromMessage(incoming, portalAgentId, { subject })
  const event = readEvent(expected.dedup_key + ':verified')
  return event?.source === 'a2a' && event.event_type === expected.event_type &&
    isDeepStrictEqual(event.payload, { ...(expected.payload as object), update: true })
}
