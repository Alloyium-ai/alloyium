import { PortalEventStore } from '../src/portal/portal_event_store.ts'
import { portalEventFromMessage } from '../src/portal/portal_events.ts'
import { describe, expect, test } from 'bun:test'
import {
  ENCRYPTED_DIRECT_PLACEHOLDER,
  canRestoreDirectBody,
  verifiedDirectHistoryLine,
  readPortalHistoryLines,
  portalMessageFromDirectInjection,
  upsertPortalMessage,
  type PortalMessage,
} from '../src/portal/a2a_portal_messages.ts'

test('history tail keeps complete lines at a byte boundary and discards a partial first record', async () => {
  const file = new Blob(['old\nfirst\nsecond\n'])
  expect(await readPortalHistoryLines(file, 13)).toEqual(['first', 'second'])
  expect(await readPortalHistoryLines(file, 9)).toEqual(['second'])
  expect(await readPortalHistoryLines(new Blob(['abcdef']), 3)).toEqual([])
})

const base: PortalMessage = {
  id: 'message-1',
  channel: '@a2a-portal',
  kind: 'dm',
  from: 'agent-1',
  to: 'a2a-portal',
  type: 'reply',
  ts: '2026-07-10T21:39:08.000Z',
  body: ENCRYPTED_DIRECT_PLACEHOLDER,
  t: Date.parse('2026-07-10T21:39:08.000Z'),
}

describe('portal encrypted direct-message projection', () => {
  test('builds plaintext only from the verified direct callback route', () => {
    const message = portalMessageFromDirectInjection('decrypted reply', {
      feed: 'a2a',
      kind: 'direct',
      subject: 'alloyium.a2a.agent.a2a-portal.inbox',
      from: 'agent-1',
      to: 'a2a-portal',
      type: 'reply',
      id: 'message-1',
      ts: '2026-07-10T21:39:08.000Z',
      corr: 'request-1',
    }, 'a2a-portal', 'alloyium.a2a.')
    expect(message).toMatchObject({ id: 'message-1', channel: '@a2a-portal', body: 'decrypted reply', corr: 'request-1' })
    expect(portalMessageFromDirectInjection('x', {
      feed: 'a2a', kind: 'direct', subject: 'alloyium.a2a.agent.other.inbox', from: 'agent-1', to: 'other', type: 'reply', id: 'message-1', ts: '2026-07-10T21:39:08.000Z',
    }, 'a2a-portal', 'alloyium.a2a.')).toBeNull()
  })

  test('only a verified callback replaces a wildcard tap observation', () => {
    const messages = [{ ...base }]
    expect(upsertPortalMessage(messages, { ...base, body: '{"schema":"codex.turn.completed.v1"}' })).toBe('duplicate')
    expect(messages[0].body).toBe(ENCRYPTED_DIRECT_PLACEHOLDER)
    expect(upsertPortalMessage(messages, { ...base, body: 'decrypted reply' }, true)).toBe('updated')
    expect(messages).toHaveLength(1)
    expect(messages[0].body).toBe('decrypted reply')
    expect(upsertPortalMessage(messages, { ...base, body: 'different duplicate' })).toBe('duplicate')
    expect(messages[0].body).toBe('decrypted reply')
    expect(upsertPortalMessage(messages, { ...base, body: 'verified correction', from: 'agent-1' }, true)).toBe('updated')
    expect(messages[0].body).toBe('verified correction')
  })
})

describe('restoring verified direct replies', () => {
  const subject = 'alloyium.a2a.agent.a2a-portal.inbox'
  const reply = { ...base, body: 'Verified receipt' }

  test('new callback records retain local provenance even without an event database', () => {
    const { verifiedDirect, ...message } = JSON.parse(verifiedDirectHistoryLine(reply))
    const unavailable = () => { throw Error('unexpected lookup') }
    expect(canRestoreDirectBody(base, message, verifiedDirect, base.to, subject, unavailable)).toBe(true)
    expect(canRestoreDirectBody(base, message, 'true', base.to, subject, unavailable)).toBe(false)
    expect(canRestoreDirectBody(reply, message, true, base.to, subject, unavailable)).toBe(false)
    expect(message).toEqual(reply)
  })

  for (const body of [reply.body, '{"schema":"example.delta.v1"}']) {
    test('unmarked history requires an exact verified event for ' + body, () => {
      const store = new PortalEventStore()
      try {
        const incoming = { ...reply, body }
        const input = portalEventFromMessage(incoming, base.to, { subject })
        const allowed = (m = incoming, route = subject) =>
          canRestoreDirectBody(base, m, undefined, base.to, route, key => store.readByDedupKey(key))
        store.append(input)
        expect(allowed()).toBe(false)
        store.append({
          ...input, dedup_key: input.dedup_key + ':verified',
          payload: { ...(input.payload as object), update: true },
        })
        expect(allowed()).toBe(true)
        expect(allowed({ ...incoming, body: 'other text' })).toBe(false)
        expect(allowed(incoming, 'other.inbox')).toBe(false)
        expect(allowed({ ...incoming, corr: 'other' })).toBe(false)
        expect(allowed({ ...incoming, from: 'unrelated' })).toBe(false)
      } finally { store.close() }
    })
  }
})
