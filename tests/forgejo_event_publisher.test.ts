import { describe, expect, test } from 'bun:test'
import { sanitizeBridgeConfig } from '../src/forgejo/forgejo_event_config.ts'
import { AlertTracker, BridgeMetrics } from '../src/forgejo/forgejo_event_metrics.ts'
import type { EventBus, PublishAck, StreamEnsureResult } from '../src/forgejo/forgejo_event_nats.ts'
import { OutboxPublisher } from '../src/forgejo/forgejo_event_publisher.ts'
import { ForgejoEventSpool, type OutboxInsert } from '../src/forgejo/forgejo_event_spool.ts'

function row(eventId: string, orderKey: string): OutboxInsert {
  return { eventId, eventType: 'pr.x', via: 'webhook', orderKey, subject: 'forgejo.v1.a.b.pr.1.x', payload: new Uint8Array([1]), state: 'pending', reason: null }
}

class OnceFailingBus implements EventBus {
  order: string[] = []
  failures = new Set<string>()
  connected() { return true }
  async ensureStream(): Promise<StreamEnsureResult> { return 'present' }
  async publish(_subject: string, _payload: Uint8Array, msgID: string): Promise<PublishAck> {
    if (this.failures.delete(msgID)) throw new Error('publish timeout')
    this.order.push(msgID)
    return { stream: 'FORGEJO_EVENTS', streamSeq: this.order.length, duplicate: false }
  }
  async close() {}
}

describe('publish order per order key', () => {
  test('a failed event holds back the later events of its key; another key continues', async () => {
    const spool = new ForgejoEventSpool(':memory:')
    const clock = { t: 1_000_000 }
    spool.commitObservation({ repoId: 1, object: 'pr:1', expectedVersion: null, nextState: null, outbox: [row('a1', '1|pr:1'), row('a2', '1|pr:1'), row('b1', '1|pr:2'), row('a3', '1|pr:1')], coalesceUpToRowid: 0, reason: null, now: clock.t })
    const bus = new OnceFailingBus()
    bus.failures.add('a1')
    const config = sanitizeBridgeConfig({})
    const publisher = new OutboxPublisher({ config: () => config, spool: () => spool, bus, metrics: new BridgeMetrics(), log: () => {}, alerts: new AlertTracker(() => {}), now: () => clock.t, random: () => 0 })

    expect(await publisher.runOnce()).toBe('published')
    expect(bus.order).toEqual(['b1'])
    clock.t += config.tunables.workerIdleMs
    expect(await publisher.runOnce()).toBe('idle')
    expect(bus.order).toEqual(['b1'])
    clock.t += config.tunables.retryMaxMs
    expect(await publisher.runOnce()).toBe('published')
    expect(bus.order).toEqual(['b1', 'a1', 'a2', 'a3'])
    spool.close()
  })

  test('with no fault the rows go out in commit order', async () => {
    const spool = new ForgejoEventSpool(':memory:')
    spool.commitObservation({ repoId: 1, object: 'pr:1', expectedVersion: null, nextState: null, outbox: [row('a1', 'k1'), row('b1', 'k2'), row('a2', 'k1'), row('b2', 'k2')], coalesceUpToRowid: 0, reason: null, now: 1 })
    const bus = new OnceFailingBus()
    const config = sanitizeBridgeConfig({})
    const publisher = new OutboxPublisher({ config: () => config, spool: () => spool, bus, metrics: new BridgeMetrics(), log: () => {}, alerts: new AlertTracker(() => {}), now: () => 1 })
    expect(await publisher.runOnce()).toBe('published')
    expect(bus.order).toEqual(['a1', 'b1', 'a2', 'b2'])
    spool.close()
  })
})
