import { describe, expect, test } from 'bun:test'
import { createPortalEvent } from '../src/portal/portal_events.ts'
import { buildPortalProjection, PortalProjections } from '../src/portal/portal_projections.ts'

describe('portal_projections', () => {
  test('builds channel and message projections from portal events', () => {
    const events = [
      createPortalEvent({
        seq: 1,
        source: 'a2a',
        event_type: 'a2a.message.v1',
        resource: { kind: 'channel', id: 'ops' },
        scope: { channels: ['ops'], recipients: ['agent-1'] },
        payload: { id: 'm1', channel: 'ops', from: 'a', to: 'topic:ops', type: 'msg', body: 'one' },
      }),
      createPortalEvent({
        seq: 2,
        source: 'a2a',
        event_type: 'a2a.message.v1',
        resource: { kind: 'channel', id: 'ops' },
        scope: { channels: ['ops'], recipients: ['agent-1'] },
        payload: { id: 'm2', channel: 'ops', from: 'b', to: 'topic:ops', type: 'msg', body: 'two' },
      }),
    ]
    const projection = buildPortalProjection(events)
    expect(projection.snapshot().channels).toEqual([
      { name: 'ops', count: 2, last_seq: 2, last_ts: expect.any(String), last_from: 'b' },
    ])
    expect(projection.snapshot({ channels: ['ops'] }).messages.map((m) => m.body)).toEqual(['one', 'two'])
  })

  test('replaces a message projection when decrypted plaintext reuses its envelope id', () => {
    const projections = new PortalProjections(10)
    projections.apply(createPortalEvent({
      seq: 1,
      source: 'a2a',
      event_type: 'a2a.message.v1',
      resource: { kind: 'peer', id: '@a2a-portal' },
      payload: { id: 'encrypted-1', channel: '@a2a-portal', from: 'agent-1', to: 'a2a-portal', body: '[encrypted direct message]' },
    }))
    projections.apply(createPortalEvent({
      seq: 2,
      source: 'a2a',
      event_type: 'a2a.message.v1',
      resource: { kind: 'peer', id: '@a2a-portal' },
      payload: { id: 'encrypted-1', channel: '@a2a-portal', from: 'agent-1', to: 'a2a-portal', body: 'decrypted reply', update: true },
    }))
    const snapshot = projections.snapshot()
    expect(snapshot.messages).toHaveLength(1)
    expect(snapshot.messages[0]).toMatchObject({ id: 'encrypted-1', body: 'decrypted reply', seq: 2 })
  })
})
