import { test, expect } from 'bun:test'
import { openSpool } from '../portable/forge-events.ts'
import { ledger } from '../portable/ledger.ts'
import { assign, bind, start, ticket, verdict, dispatchStart } from '../portable/tickets.ts'
import { operation, retry } from '../portable/reliability.ts'
import { checkDiff, review } from '../portable/review-policy.ts'
import { marker } from '../portable/revision.ts'
import { preferences } from '../portable/development.ts'
import { diffPull } from '../portable/forge/forgejo_event_observe.ts'
import { fullName } from '../portable/forge-common.ts'
import { resolve } from 'node:path'

const head = 'a'.repeat(40),
  base = 'b'.repeat(40)
const pr = {
  number: 2,
  repoId: 1,
  repoFullName: fullName,
  headSha: head,
  baseSha: base,
  headRef: 'work',
  baseRef: 'main',
  draft: false,
  state: 'open',
  author: 'author',
  merged: false,
  labels: [],
  updatedAt: null,
  closedAt: null,
  createdAt: null,
  mergedAt: null,
  mergeCommitSha: null,
}
const native = {
  id: 7,
  reviewer: 'reviewer',
  state: 'REQUEST_CHANGES',
  commitId: head,
  dismissed: false,
  official: true,
  stale: false,
  submittedAt: null,
  updatedAt: null,
}
const now = '2026-01-01T00:00:00Z'
const first = diffPull(null, pr, [native], 32, now)
const event = {
  repo: { id: 1 },
  event_type: 'review.changes_requested',
  event_id: 'f'.repeat(32),
  pr: first.events[0].pr,
  review: first.events[1].review,
} as any
const pub = Buffer.alloc(32, 3).toString('base64')
const registry = { get: async () => pub }
const forge = { reader: { getPull: async () => pr, listReviews: async () => [native] } } as any
test('receipt covers every component of a comparison and detects base-only movement', () => {
  const m = marker(1, 2, head, 'main', base)
  for (const n of [
    marker(2, 2, head, 'main', base),
    marker(1, 3, head, 'main', base),
    marker(1, 2, head, 'main', head),
    marker(1, 2, base, 'main', base),
    marker(1, 2, head, 'release', base),
  ])
    expect(n).not.toBe(m)
  expect(() => marker(1, 2, head, 'main', null)).toThrow()
  expect(diffPull(first.next, { ...pr, baseSha: head }, [native], 32, now).events[0].kind).toBe(
    'pr.retargeted',
  )
})
test('one active observation per PR, a single follow-up while reading, terminal parking', () => {
  const { db, enqueue, reading } = openSpool(':memory:')
  for (let i = 0; i < 100; i++) enqueue(2, 'sweep-' + i)
  expect(db.query('SELECT num FROM hints').all()).toHaveLength(1)
  reading(2)
  enqueue(2, 'fresh-a')
  enqueue(2, 'fresh-b')
  expect(db.query('SELECT num FROM hints WHERE due IS NOT NULL').all()).toHaveLength(2)
  db.close()
  expect(retry(Error('private detail'), 1, 0).decision).toBe('retry')
  expect(retry(Error('private detail'), 8, 0).decision).toBe('park')
  expect(JSON.stringify(retry(Error('private detail'), 1, 0))).not.toContain('private detail')
})
test('a retried job holds its own lane, independent work continues and replay preserves progress', () => {
  const l = ledger(':memory:')
  for (const [id, n] of [
    ['a', 2],
    ['b', 2],
    ['c', 3],
  ] as const)
    l.accept(id, n, 'test', new Uint8Array([1]))
  const a = l.next()!
  l.checkpoint(a, 'brain', { result: 'commented', comment: 5 })
  l.fail(a, Error('lost'), Date.now())
  expect(l.next()!.id).toEqual('c')
  l.fail({ ...a, tries: 7 }, Error('lost'), Date.now())
  expect(l.replay('a')).toBeTrue()
  expect(l.replay('a')).toBeFalse()
  expect(l.next()!.stage).toBe('brain')
  expect(JSON.parse(l.next()!.info).comment).toBe(5)
  expect(l.accept('a', 2, 'test', new Uint8Array([2]))).toBe(0)
  l.db.close()
})
test('queued dispatch uses validated preferences, and a handoff fences stale starts', async () => {
  const l = ledger(':memory:')
  const options = { backend: 'pi', endpoint: 'local', effort: 'high', model: 'local/model' }
  for (const v of [
    { endpoint: 'http://localhost' },
    { backend: 'unknown' },
    { effort: 'bogus' },
    { key: 'x' },
    [],
  ])
    expect(() => preferences(v)).toThrow()
  expect(assign(l, 1, 2, 'worker', pub, 'queued', options)).toBe(1)
  expect(assign(l, 1, 2, 'worker', pub, 'queued', options)).toBe(1)
  expect(() => assign(l, 1, 2, 'other', pub, 'self', null)).toThrow()
  expect(start(l, 1, 2)).toBe('queued')
  const j = l.next()!
  let count = 0
  await dispatchStart(l, j, registry, async (to, body) => {
    count++
    expect(to).toBe('worker')
    expect(JSON.parse(body).execution).toEqual(options)
  })
  expect(assign(l, 1, 2, 'other', pub, 'self', null, 1)).toBe(2)
  expect(
    await dispatchStart(l, j, registry, async () => {
      count++
    }),
  ).toBe('superseded')
  expect(start(l, 1, 2)).toBe('observed')
  expect(count).toBe(1)
  expect(ticket(l, 1, 2)?.execution).toBe('null')
  l.db.close()
})
test('changes requested goes only to the pinned implementation agent, with stable identity across retries', async () => {
  const l = ledger(':memory:')
  const sent: string[] = []
  const send = async (to: string, body: string, id: string) => {
    expect(to).toBe('owner-a')
    expect(JSON.parse(body).review).toBe(7)
    sent.push(id)
  }
  const reviewers = ['reviewer']
  await expect(verdict(l, event, forge, registry, send, reviewers)).rejects.toThrow('owner_unbound')
  assign(l, 1, 11, 'owner-a', pub, 'self', null)
  bind(l, 1, 11, 2, 'work')
  expect(() => bind(l, 1, 11, 2, 'other')).toThrow()
  for (const wrong of [
    { stale: true },
    { dismissed: true },
    { reviewer: 'other' },
    { commitId: base },
    { state: 'APPROVED' },
  ]) {
    const altered = { reader: { ...forge.reader, listReviews: async () => [{ ...native, ...wrong }] } }
    expect(await verdict(l, event, altered as any, registry, send, reviewers)).toEqual('superseded')
  }
  expect(await verdict(l, event, forge, registry, send, ['other'])).toBe('ineligible')
  await expect(
    verdict(l, event, forge, { get: async () => Buffer.alloc(32, 1).toString('base64') }, send, reviewers),
  ).rejects.toThrow('owner_key_changed')
  await expect(
    verdict(
      l,
      event,
      forge,
      registry,
      async (...args) => {
        await send(...args)
        throw Error('lost')
      },
      reviewers,
    ),
  ).rejects.toThrow('lost')
  await verdict(l, event, forge, registry, send, reviewers)
  await verdict(l, event, forge, registry, send, reviewers)
  expect(sent).toHaveLength(2)
  expect(sent[0]).toBe(sent[1])
  expect(sent[0]).not.toBe(operation('another'))
  l.db.close()
})
test('review coverage includes deletions, renames, quoted paths and partial diffs', () => {
  for (const path of ['src/remove.ts', 'migrations/remove.sql', '.forgejo/workflows/test.yml']) {
    const patch =
      'diff --git a/' + path + ' b/' + path + '\n--- a/' + path + '\n+++ /dev/null\n@@ -1 +0,0 @@\n-old\n'
    expect(checkDiff(patch).flags.length).toBeGreaterThan(0)
  }
  expect(checkDiff('rename from migrations/prior.sql\nrename to notes.txt').flags.join()).toContain(
    'migration',
  )
  expect(checkDiff('--- "a/deleted source.py"\n+++ /dev/null').flags.join()).toContain('test file')
  expect(checkDiff('diff --git a/x b/x\nBinary files differ').partial).toBeTrue()
})
test('model fallback is visible in the comment and metadata and omits provider text', async () => {
  const before = process.env.ALLOYIUM_KNOWLEDGE_DIR
  process.env.ALLOYIUM_KNOWLEDGE_DIR = resolve(import.meta.dir, '../knowledge')
  const model = Bun.serve({
    port: 0,
    hostname: '127.0.0.1',
    fetch: () => new Response('private', { status: 503 }),
  })
  try {
    let message = ''
    const api = {
      reader: forge.reader,
      async *pages() {
        yield { user: { login: 'alloyium-review' }, body: '<!-- alloyium-review:' + head + ' -->' }
      },
      request: async (path: string, body?: string) => {
        if (body) {
          message = body
          return Response.json({ id: 17 })
        }
        return new Response('diff --git a/x b/x\n+++ b/x\n+ok')
      },
    }
    const info: any = {}
    await review(api as any, event, { url: model.url.href, model: 'test', secret: '' }, info)
    expect(info).toMatchObject({ comment: 17, mode: 'fallback', reason: 'model_http' })
    expect(message).toContain('Model unavailable')
    expect(message).not.toContain('private')
  } finally {
    model.stop(true)
    if (before === undefined) delete process.env.ALLOYIUM_KNOWLEDGE_DIR
    else process.env.ALLOYIUM_KNOWLEDGE_DIR = before
  }
})
