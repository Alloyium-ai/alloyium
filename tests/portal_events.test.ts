import { describe, expect, test } from 'bun:test'
import {
  createPortalEvent,
  isPortalEventEnvelope,
  portalEventFromMessage,
  portalEventMatchesScope,
  portalSnapshotEvent,
  portalReplayCursor,
  portalHeartbeatEvent,
  portalResyncRequiredEvent,
  redactPortalPayload,
  serializePortalSseEvent,
} from '../src/portal/portal_events.ts'

describe('portal_events', () => {
  test('reconnect uses the last delivered ID, with a safe bootstrap fallback', () => {
    expect(portalReplayCursor('7', '12')).toBe(7)
    expect(portalReplayCursor('0', '12')).toBe(0)
    expect(portalReplayCursor('invalid', '12')).toBe(12)
    expect(portalReplayCursor(null, '-1')).toBe(0)
  })
  test('control frames leave the replay cursor intact', () => {
    for (const event of [portalHeartbeatEvent(12), portalResyncRequiredEvent(12, {})]) {
      const frame = serializePortalSseEvent(event)
      expect(frame).toContain('event: ' + event.event_type)
      expect(frame).not.toMatch(/^id:/m)
    }
    expect(serializePortalSseEvent(portalSnapshotEvent({}, 12))).toStartWith('id: 12\n')
  })
  test('creates canonical portal.event.v1 envelopes', () => {
    const event = createPortalEvent({
      seq: 7,
      source: 'a2a',
      event_type: 'a2a.message.v1',
      resource: { kind: 'channel', id: 'ops' },
      actor: { agent_id: 'agent-1' },
      scope: { tenant: 'default', channels: ['ops'], recipients: ['agent-1'] },
      payload: { body: 'hello' },
    })
    expect(isPortalEventEnvelope(event)).toBe(true)
    expect(event.schema).toBe('portal.event.v1')
    expect(event.seq).toBe(7)
    expect(event.redaction).toEqual({ applied: true, policy: 'portal-default-v1' })
  })

  test('redacts secret-shaped keys and values recursively', () => {
    const redacted = redactPortalPayload({
      ok: true,
      token: 'should-not-survive',
      nested: {
        authorization: 'Bearer abcdefghijklmnopqrstuvwxyz',
        body: 'prefix Bearer abcdefghijklmnopqrstuvwxyz suffix',
      },
    })
    expect(redacted.token).toBe('[REDACTED]')
    expect(redacted.nested.authorization).toBe('[REDACTED]')
    expect(redacted.nested.body).toContain('[REDACTED]')
    expect(redacted.nested.body).not.toContain('abcdefghijklmnopqrstuvwxyz')
  })

  test('materializes A2A messages with deterministic dedup keys and scopes', () => {
    const input = portalEventFromMessage({
      id: 'm1',
      channel: '@agent-1',
      kind: 'dm',
      from: 'worker-1',
      to: 'agent-1',
      type: 'reply',
      thread: 't1',
      corr: 'c1',
      ts: '2026-06-29T01:00:00.000Z',
      body: '{"schema":"codex.job.completed.v1"}',
      t: 1,
    }, 'a2a-portal')
    expect(input.dedup_key).toBe('a2a:a2a.message.v1:@agent-1:m1')
    expect(input.scope?.recipients).toEqual(['worker-1', 'agent-1', 'a2a-portal'])
  })

  test('matches scoped filters and serializes named SSE frames', () => {
    const event = createPortalEvent({
      seq: 4,
      source: 'a2a',
      event_type: 'a2a.message.v1',
      resource: { kind: 'channel', id: 'ops' },
      scope: { channels: ['ops'], recipients: ['agent-1'] },
      payload: { id: 'm1' },
    })
    expect(portalEventMatchesScope(event, { channels: ['ops'] })).toBe(true)
    expect(portalEventMatchesScope(event, { channels: ['other'] })).toBe(false)
    expect(portalEventMatchesScope(event, { recipients: ['agent-1'] })).toBe(true)
    expect(serializePortalSseEvent(event)).toContain('event: a2a.message.v1')
    expect(serializePortalSseEvent(portalSnapshotEvent({}, 4))).toContain('event: portal.snapshot.v1')
  })
})
