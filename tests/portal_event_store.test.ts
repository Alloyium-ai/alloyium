import { describe, expect, test } from 'bun:test'
import { PortalEventStore } from '../src/portal/portal_event_store.ts'
import { portalEventFromSendLifecycle } from '../src/portal/portal_events.ts'

function event(id: string, channel: string, recipient = 'agent-1') {
  return {
    source: 'a2a' as const,
    event_type: 'a2a.message.v1' as const,
    resource: { kind: 'channel' as const, id: channel },
    scope: { tenant: 'default', channels: [channel], recipients: [recipient] },
    payload: { id, channel, body: 'hello' },
    dedup_key: `a2a:${channel}:${id}`,
  }
}

describe('PortalEventStore', () => {
  test('a recovered terminal reply survives an older false completion event', () => {
    const store = new PortalEventStore(':memory:')
    const common = { send_id: 'send-old', bus_id: 'bus-old', routed_to: 'agent-1', status: 'reply' }
    const old = portalEventFromSendLifecycle('portal.send.completed.v1', common, 'a2a-portal')
    const terminal = portalEventFromSendLifecycle('portal.send.completed.v1', {
      ...common, reply_id: 'reply-final', settle_ms: 2_160_000,
    }, 'a2a-portal')
    expect(store.append(old).inserted).toBe(true)
    expect(store.append(terminal).inserted).toBe(true)
    expect(store.append(terminal).inserted).toBe(false)
    expect(store.getAfter(0).events).toHaveLength(2)
    store.close()
  })
  test('appends events with monotonic seq and deduplicates upstream keys', () => {
    const store = new PortalEventStore(':memory:')
    const first = store.append(event('m1', 'ops'))
    const second = store.append(event('m2', 'ops'))
    const dupe = store.append(event('m1', 'ops'))
    expect(first.event.seq).toBe(1)
    expect(second.event.seq).toBe(2)
    expect(dupe.event.seq).toBe(1)
    expect(dupe.inserted).toBe(false)
    expect(store.getAfter(0).events.map((e) => e.seq)).toEqual([1, 2])
    store.close()
  })

  test('replays after a cursor with channel and recipient filters', () => {
    const store = new PortalEventStore(':memory:')
    store.append(event('m1', 'ops', 'agent-1'))
    const afterOps1 = store.latestSeq()
    store.append(event('m2', 'dev', 'agent-2'))
    const ops2 = store.append(event('m3', 'ops', 'agent-2')).event
    expect(store.getAfter(0, { channels: ['ops'] }).events.map((e) => (e.payload as any).id)).toEqual(['m1', 'm3'])
    expect(store.getAfter(afterOps1, { recipients: ['agent-2'] }).events.map((e) => e.seq)).toEqual([2, ops2.seq])
    store.close()
  })

  test('reports compaction gaps and snapshots latest events', () => {
    const store = new PortalEventStore(':memory:')
    store.append(event('m1', 'ops'))
    store.append(event('m2', 'ops'))
    store.append(event('m3', 'ops'))
    expect(store.compactBefore(3).deleted).toBe(2)
    const replay = store.getAfter(1)
    expect(replay.compacted).toBe(true)
    expect(replay.events.map((e) => e.seq)).toEqual([3])
    expect(store.snapshot({ limit: 2 }).last_seq).toBe(3)
    store.close()
  })
})
