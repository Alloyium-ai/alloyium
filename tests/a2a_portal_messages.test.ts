import { describe, expect, test } from 'bun:test'
import {
  ENCRYPTED_DIRECT_PLACEHOLDER,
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
