import { describe, expect, test } from 'bun:test'
import { Database } from 'bun:sqlite'
import { PortalSendOutboxStore, commitTerminalReplyAfterEvent, drainPendingTerminalReplies, type PortalSendOutboxPayload } from '../src/portal/portal_send_outbox.ts'
import { watchForReply } from '../src/portal/a2a_portal_reply_watch.ts'

function payload(id: string, queuedAt = '2026-07-04T12:00:00.000Z'): PortalSendOutboxPayload {
  return {
    schema: 'portal.send.outbox.v1',
    send_id: id,
    args: { to: 'agent-2', type: 'request', body: 'hello' },
    send_mode: 'chat',
    chat_context: null,
    thread_key: null,
    cwd: null,
    routed_to: 'agent-2',
    reply_tracking: true,
    queued_at: queuedAt,
  }
}

describe('PortalSendOutboxStore', () => {
  test('a terminal reply settles a send after the initial watcher times out', async () => {
    const db = new Database(':memory:')
    const store = new PortalSendOutboxStore(db)
    store.enqueue(payload('send-late'))
    store.claimDue({ now: '2026-07-04T12:00:01.000Z' })
    store.markPublished('send-late', 'bus-late', { ok: true, id: 'bus-late' })
    let now = 0
    const wait = await watchForReply({
      findReply: () => null, timeoutMs: 120_000, pollMs: 60_000,
      now: () => now, sleep: async ms => { now += ms },
    })
    expect(wait.status).toBe('timeout')
    const published = store.findPublishedByBusId('bus-late')
    expect(published?.reply_id).toBeNull()
    expect(commitTerminalReplyAfterEvent(store, published!.id, 'final-1', 'reply', 2_160_000, () => false)).toBeNull()
    expect(store.findPublishedByBusId('bus-late')?.reply_id).toBeNull()
    const recovered = new PortalSendOutboxStore(db)
    expect(recovered.pendingTerminalReplies()).toMatchObject([{ id: 'send-late', pending_reply_id: 'final-1', pending_reply_status: 'reply' }])
    expect(drainPendingTerminalReplies(recovered, () => false)).toEqual({ settled: 0, failed: true })
    expect(recovered.pendingTerminalReplies()).toHaveLength(1)
    expect(drainPendingTerminalReplies(recovered, () => true)).toEqual({ settled: 1, failed: false })
    expect(recovered.pendingTerminalReplies()).toEqual([])
    expect(recovered.recordTerminalReply(published!.id, 'final-1', 'reply')).toBeNull()
    expect(recovered.findPublishedByBusId('bus-late')?.reply_status).toBe('reply')
  })

  test('an existing outbox table gains the reply columns without losing sends', () => {
    const db = new Database(':memory:')
    db.exec(`CREATE TABLE portal_send_outbox (
      id TEXT PRIMARY KEY, status TEXT NOT NULL, attempts INTEGER NOT NULL,
      next_attempt_at TEXT NOT NULL, locked_at TEXT, created_at TEXT NOT NULL,
      updated_at TEXT NOT NULL, payload_json TEXT NOT NULL, bus_id TEXT,
      response_json TEXT, last_error TEXT
    )`)
    db.prepare(`INSERT INTO portal_send_outbox
      (id, status, attempts, next_attempt_at, created_at, updated_at, payload_json)
      VALUES (?, 'published', 1, ?, ?, ?, ?)`)
      .run('legacy-send', '2026-07-04T12:00:00.000Z', '2026-07-04T12:00:00.000Z',
        '2026-07-04T12:00:00.000Z', JSON.stringify(payload('legacy-send')))
    const store = new PortalSendOutboxStore(db)
    expect(store.read('legacy-send')).toMatchObject({ id: 'legacy-send', status: 'published', reply_status: null })
    expect((db.prepare('PRAGMA table_info(portal_send_outbox)').all() as Array<{ name: string }>).map(row => row.name))
      .toContain('reply_id')
    expect((db.prepare('PRAGMA table_info(portal_send_outbox)').all() as Array<{ name: string }>).map(row => row.name))
      .toContain('pending_reply_id')
  })
  test('enqueue -> claim -> published preserves payload and records bus id', () => {
    const store = new PortalSendOutboxStore(new Database(':memory:'))
    store.enqueue(payload('send-1'))

    const claimed = store.claimDue({ now: '2026-07-04T12:00:01.000Z' })
    expect(claimed).toHaveLength(1)
    expect(claimed[0].id).toBe('send-1')
    expect(claimed[0].status).toBe('publishing')
    expect(claimed[0].attempts).toBe(1)
    expect(claimed[0].payload.args.to).toBe('agent-2')

    const published = store.markPublished('send-1', 'bus-1', { ok: true, id: 'bus-1' }, '2026-07-04T12:00:02.000Z')
    expect(published.status).toBe('published')
    expect(published.bus_id).toBe('bus-1')
    expect(published.response).toEqual({ ok: true, id: 'bus-1' })
    expect(store.counts()).toMatchObject({ queued: 0, publishing: 0, published: 1, failed: 0 })
  })

  test('retry returns a claimed row to the due queue without losing attempts', () => {
    const store = new PortalSendOutboxStore(new Database(':memory:'))
    store.enqueue(payload('send-2'))
    const [claimed] = store.claimDue({ now: '2026-07-04T12:00:01.000Z' })
    expect(claimed.attempts).toBe(1)

    const retry = store.markRetry('send-2', 'nats down', '2026-07-04T12:00:10.000Z', '2026-07-04T12:00:02.000Z')
    expect(retry.status).toBe('queued')
    expect(retry.attempts).toBe(1)
    expect(store.claimDue({ now: '2026-07-04T12:00:09.000Z' })).toHaveLength(0)

    const [again] = store.claimDue({ now: '2026-07-04T12:00:10.000Z' })
    expect(again.id).toBe('send-2')
    expect(again.attempts).toBe(2)
  })

  test('stale publishing rows are reclaimed', () => {
    const store = new PortalSendOutboxStore(new Database(':memory:'))
    store.enqueue(payload('send-3'))
    expect(store.claimDue({ now: '2026-07-04T12:00:01.000Z' })).toHaveLength(1)
    expect(store.claimDue({ now: '2026-07-04T12:00:20.000Z', staleMs: 60_000 })).toHaveLength(0)

    const reclaimed = store.claimDue({ now: '2026-07-04T12:02:02.000Z', staleMs: 60_000 })
    expect(reclaimed).toHaveLength(1)
    expect(reclaimed[0].attempts).toBe(2)
  })
})
