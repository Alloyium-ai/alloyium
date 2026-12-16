import { afterEach, beforeEach, describe, expect, test } from 'bun:test'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { ForgejoEventSpool, ObservedVersionConflict, type DeliveryRecord, type OutboxInsert } from '../src/forgejo/forgejo_event_spool.ts'

let dir = ''
let path = ''
beforeEach(() => {
  dir = mkdtempSync(join(tmpdir(), 'forgejo-spool-'))
  path = join(dir, 'spool', 'spool.sqlite3')
})
afterEach(() => rmSync(dir, { recursive: true, force: true }))

function delivery(uuid: string, overrides: Partial<DeliveryRecord> = {}): DeliveryRecord {
  const body = new TextEncoder().encode('{"number":1}')
  return { deliveryUuid: uuid, receivedAt: 1_000, event: 'pull_request', eventType: 'pull_request', repoId: 7, repoFullName: 'a/b', object: 'pr:1', hintKind: 'pr', body, bodyBytes: body.byteLength, state: 'pending', reason: null, ...overrides }
}

function outbox(eventId: string): OutboxInsert {
  return { eventId, eventType: 'pr.opened', via: 'webhook', orderKey: '7|pr:1', subject: 'forgejo.v1.a.b.pr.1.opened', payload: new TextEncoder().encode('{}'), state: 'pending', reason: null }
}

describe('ForgejoEventSpool', () => {
  test('a second delivery with the same UUID is a duplicate and adds no row', () => {
    const spool = new ForgejoEventSpool(path)
    expect(spool.recordDelivery(delivery('u1'))).toBe('inserted')
    expect(spool.recordDelivery(delivery('u1'))).toBe('duplicate')
    expect(spool.stats(2_000).inbox.pending).toBe(1)
    spool.close()
  })

  test('a pending delivery survives a close and a reopen of the file', () => {
    const first = new ForgejoEventSpool(path)
    first.recordDelivery(delivery('u1'))
    first.close()
    const second = new ForgejoEventSpool(path)
    expect(second.nextDue(2_000)?.deliveryUuid).toBe('u1')
    second.close()
  })

  test('commitObservation writes state, outbox and finishes the coalesced rows in one step', () => {
    const spool = new ForgejoEventSpool(path)
    spool.recordDelivery(delivery('u1'))
    spool.recordDelivery(delivery('u2'))
    const upTo = spool.maxRowid()
    spool.recordDelivery(delivery('u3', { receivedAt: 1_500 }))
    expect(spool.pendingForObject(7, 'pr:1', upTo).map((r) => r.deliveryUuid)).toEqual(['u1', 'u2'])
    const inserted = spool.commitObservation({ repoId: 7, object: 'pr:1', expectedVersion: null, nextState: '{"type":"pr"}', outbox: [outbox('e1'), outbox('e1')], coalesceUpToRowid: upTo, reason: 'changed', now: 3_000 })
    expect(inserted).toBe(1)
    expect(spool.getObserved(7, 'pr:1')).toEqual({ state: '{"type":"pr"}', version: 1 })
    expect(spool.stats(3_000).inbox).toMatchObject({ pending: 1, processed: 2 })
    expect(spool.nextDue(3_000)?.deliveryUuid).toBe('u3')
    expect(spool.pendingHeads(3_000, 10).map((r) => r.eventId)).toEqual(['e1'])
    spool.close()
  })

  test('an event id already in the outbox is not added again', () => {
    const spool = new ForgejoEventSpool(path)
    spool.commitObservation({ repoId: 7, object: 'pr:1', expectedVersion: null, nextState: null, outbox: [outbox('e1')], coalesceUpToRowid: 0, reason: 'changed', now: 1 })
    spool.markPublished(spool.pendingHeads(1, 10)[0].seq, { streamSeq: 1, duplicate: false }, 2)
    expect(spool.commitObservation({ repoId: 7, object: 'pr:1', expectedVersion: null, nextState: null, outbox: [outbox('e1')], coalesceUpToRowid: 0, reason: 'changed', now: 3 })).toBe(0)
    expect(spool.pendingHeads(3, 10)).toEqual([])
    spool.close()
  })

  test('a version conflict rolls the whole commit back', () => {
    const spool = new ForgejoEventSpool(path)
    spool.recordDelivery(delivery('u1'))
    spool.commitObservation({ repoId: 7, object: 'pr:1', expectedVersion: null, nextState: '{"v":1}', outbox: [], coalesceUpToRowid: 0, reason: 'changed', now: 1 })
    expect(() => spool.commitObservation({ repoId: 7, object: 'pr:1', expectedVersion: 5, nextState: '{"v":2}', outbox: [outbox('e9')], coalesceUpToRowid: spool.maxRowid(), reason: 'changed', now: 2 })).toThrow(ObservedVersionConflict)
    expect(spool.pendingHeads(2, 10)).toEqual([])
    expect(spool.stats(2).inbox.pending).toBe(1)
    spool.close()
  })

  test('defer moves a delivery later and counts a fault attempt only when asked', () => {
    const spool = new ForgejoEventSpool(path)
    spool.recordDelivery(delivery('u1'))
    spool.defer('u1', 5_000, 'forgejo_api_unreachable', true)
    expect(spool.nextDue(4_999)).toBeNull()
    expect(spool.nextDue(5_000)).toMatchObject({ deliveryUuid: 'u1', attempts: 1 })
    spool.defer('u1', 6_000, null, false)
    expect(spool.nextDue(6_000)).toMatchObject({ attempts: 1 })
    spool.close()
  })

  test('prune steps delete old finished rows, then the oldest finished rows above the byte cap, never a pending row', () => {
    const spool = new ForgejoEventSpool(path)
    const big = new Uint8Array(100)
    spool.recordDelivery(delivery('old', { state: 'ignored', reason: 'x', receivedAt: 0, body: big, bodyBytes: 100 }))
    spool.recordDelivery(delivery('mid', { state: 'ignored', reason: 'x', receivedAt: 10_000, body: big, bodyBytes: 100 }))
    spool.recordDelivery(delivery('new', { state: 'ignored', reason: 'x', receivedAt: 20_000, body: big, bodyBytes: 100 }))
    spool.recordDelivery(delivery('pending', { receivedAt: 0, body: big, bodyBytes: 100 }))
    expect(spool.pruneStep(25_000, 20_000, 1_000, 10)).toEqual({ inbox: 1, outbox: 0, more: false })
    expect(spool.pruneStep(25_000, 20_000, 200, 10)).toEqual({ inbox: 1, outbox: 0, more: false })
    expect(spool.stats(25_000).inbox).toMatchObject({ pending: 1, ignored: 1 })
    expect(spool.pruneStep(25_000, 1, 0, 10)).toEqual({ inbox: 1, outbox: 0, more: false })
    expect(spool.stats(25_000)).toMatchObject({ inbox: { pending: 1, ignored: 0 }, bodyBytes: 100 })
    spool.close()
  })

  test('one prune step deletes at most its batch of rows, and the steps finish a large over-cap spool', () => {
    const spool = new ForgejoEventSpool(path)
    const body = new Uint8Array(1_000)
    const db = (spool as unknown as { db: { transaction: (fn: () => void) => () => void } }).db
    db.transaction(() => {
      for (let i = 0; i < 2_000; i++) spool.recordDelivery(delivery(`u${i}`, { state: 'processed', reason: 'changed', receivedAt: i, body, bodyBytes: 1_000 }))
    })()
    spool.recordDelivery(delivery('keep-pending', { receivedAt: 0, body, bodyBytes: 1_000 }))
    const first = spool.pruneStep(10_000, 86_400_000, 100_000, 50)
    expect(first).toEqual({ inbox: 50, outbox: 0, more: true })
    let steps = 1
    while (spool.pruneStep(10_000, 86_400_000, 100_000, 50).more) steps++
    expect(steps).toBeLessThanOrEqual(Math.ceil(1_901 / 50) + 1)
    expect(spool.stats(10_000)).toMatchObject({ inbox: { pending: 1 }, bodyBytes: 100_000 })
    spool.close()
  })

  test('the trigger-kept totals always equal a full count of the inbox', () => {
    const spool = new ForgejoEventSpool(path)
    spool.recordDelivery(delivery('a', { bodyBytes: 10 }))
    spool.recordDelivery(delivery('b', { bodyBytes: 20 }))
    spool.recordDelivery(delivery('c', { state: 'rejected', reason: 'x', bodyBytes: 30 }))
    spool.recordDelivery(delivery('a', { bodyBytes: 999 }))
    spool.finish('b', 'failed', 'x', 5)
    spool.commitObservation({ repoId: 7, object: 'pr:1', expectedVersion: null, nextState: null, outbox: [], coalesceUpToRowid: spool.maxRowid(), reason: 'changed', now: 6 })
    spool.pruneStep(100_000, 1, 0, 1)
    const db = (spool as unknown as { db: { query: (sql: string) => { all: () => unknown[] } } }).db
    const full = Object.fromEntries((db.query('SELECT state, COUNT(*) AS n, SUM(body_bytes) AS b FROM inbox GROUP BY state').all() as { state: string; n: number; b: number }[]).map((r) => [r.state, [r.n, r.b]]))
    const kept = Object.fromEntries((db.query('SELECT state, rows, body_bytes FROM inbox_totals WHERE rows > 0').all() as { state: string; rows: number; body_bytes: number }[]).map((r) => [r.state, [r.rows, r.body_bytes]]))
    expect(kept).toEqual(full)
    spool.close()
  })

  test('a spool file of another schema version is refused, not rewritten', () => {
    const first = new ForgejoEventSpool(path)
    ;(first as unknown as { db: { exec: (sql: string) => void } }).db.exec('PRAGMA user_version = 1')
    first.close()
    expect(() => new ForgejoEventSpool(path)).toThrow('spool_schema_mismatch')
  })

  test('stats report the age of the oldest pending delivery', () => {
    const spool = new ForgejoEventSpool(path)
    spool.recordDelivery(delivery('u1', { receivedAt: 1_000 }))
    expect(spool.stats(4_000).oldestPendingAgeMs).toBe(3_000)
    expect(spool.probeWritable(4_000)).toBe(true)
    spool.close()
  })
})
