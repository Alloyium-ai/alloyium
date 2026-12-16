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
