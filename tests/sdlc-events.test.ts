import { expect, test } from 'bun:test'
import { randomUUID } from 'node:crypto'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join, resolve } from 'node:path'
import { computeForgejoSignature } from '../portable/forge/forgejo_event_webhook.ts'
import {
  buildEnvelope,
  createEnvelopeSigner,
  signEnvelope,
  encodeEnvelope,
} from '../portable/forge/forgejo_event_envelope.ts'
import { generateEd25519Keypair } from '../onboard.ts'
import { accept, openSpool } from '../portable/forge-events.ts'
import { bot, fullName, owner, name, publisher, type Forge } from '../portable/forge-common.ts'
import { checkDiff, trusted, review, modelConfig, modelOpinion } from '../portable/review-policy.ts'
import { marker } from '../portable/revision.ts'
import { diffPull } from '../portable/forge/forgejo_event_observe.ts'

const key = crypto.getRandomValues(new Uint8Array(32))
const repo = { id: 17, full_name: fullName }
const sha = 'a'.repeat(40)
const pull = {
  repoId: repo.id,
  repoFullName: fullName,
  number: 2,
  headSha: sha,
  baseRef: 'main',
  baseSha: 'b'.repeat(40),
  headRef: 'feature',
  state: 'open',
  draft: false,
  merged: false,
  author: 'alex',
  mergeCommitSha: null,
  labels: [],
  createdAt: null,
  updatedAt: null,
  closedAt: null,
  mergedAt: null,
}
const input = { repository: repo, pull_request: { number: 2 } }
const bytes = JSON.stringify(input)
function request(
  body = bytes,
  event = 'pull_request',
  signature = computeForgejoSignature(key, body),
  id = randomUUID(),
) {
  return new Request('http://fixture.invalid/hooks/forgejo', {
    method: 'POST',
    body,
    headers: {
      'X-Forgejo-Delivery': id,
      'X-Forgejo-Signature': signature,
      'X-Forgejo-Event': event,
    },
  })
}
const noWrite = () => {
  throw Error('Should not enqueue')
}
test('requires a valid raw-body signature, a UUID and bounded JSON', async () => {
  expect(
    await accept(request(bytes + ' ', 'pull_request', computeForgejoSignature(key, bytes)), key, 17, noWrite),
  ).toBe(401)
  expect(await accept(request('['), key, 17, noWrite)).toBe(400)
  expect(await accept(request(bytes, 'pull_request', undefined, 'bad' as any), key, 17, noWrite)).toBe(400)
  expect(await accept(request('a'.repeat(2 * 1024 * 1024 + 1)), key, 17, noWrite)).toBe(413)
})
test('rejects another repo, ignores bot comment feedback and unrelated events', async () => {
  expect(await accept(request(), key, 18, noWrite)).toBe(403)
  expect(await accept(request(bytes.replace('hello-alloyium', 'other')), key, 17, noWrite)).toBe(403)
  for (const kind of ['pull_request_comment', 'issue_comment', 'ping'])
    expect(await accept(request(bytes, kind), key, 17, noWrite)).toBe(204)
})
test('webhook retries produce one durable hint and a single persisted outbox event', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'forge-events-'))
  try {
    const path = join(dir, 'queue.db')
    const first = openSpool(path)
    const delivery = randomUUID()
    for (let i = 0; i < 2; i++)
      expect(await accept(request(bytes, 'pull_request', undefined, delivery), key, 17, first.enqueue)).toBe(
        202,
      )
    first.db.close()
    const second = openSpool(path)
    expect(second.db.query('SELECT num FROM hints').all()).toEqual([{ num: 2 }])
    const item = { id: 'one', subject: 'test', bytes: new Uint8Array([1]) }
    second.commit(delivery, 2, { state: 'open' }, [item, item])
    second.db.close()
    const third = openSpool(path)
    expect(third.db.query('SELECT id FROM outbox').all()).toEqual([{ id: 'one' }])
    expect(third.db.query('SELECT num FROM hints WHERE due IS NOT NULL').all()).toEqual([])
    third.db.close()
  } finally {
    rmSync(dir, { recursive: true })
  }
})
const now = '2026-01-01T00:00:00Z'
const opened = diffPull(null, pull, [], 10, now)
const env = buildEnvelope(
  {
    repo,
    owner,
    name,
    object: 'pr:2',
    observedAt: now,
    instance: 'local',
    via: 'webhook',
    delivery: randomUUID(),
    publisher,
  },
  opened.events[0],
)
test('the worker requires the configured signer, exact subject and target', async () => {
  const pair = await generateEd25519Keypair()
  const pub = Buffer.from(pair.pubB64, 'base64')
  const signer = await createEnvelopeSigner(publisher, Buffer.from(pair.seedB64), pub)
  const event = await signEnvelope(env, signer)
  const subject = 'forgejo.v1.alloyium.hello-alloyium.pr.2.opened'
  const raw = encodeEnvelope(event)
  expect(await trusted(raw, subject, 17, pub)).toEqual(event)
  expect(await trusted(raw, subject, 19, pub)).toBeNull()
  expect(await trusted(raw, subject + 'x', 17, pub)).toBeNull()
  expect(await trusted(encodeEnvelope({ ...event, observed_at: 'tampered' }), subject, 17, pub)).toBeNull()
  expect(await trusted(raw, subject, 17, key)).toBeNull()
  expect(await trusted(encodeEnvelope(env), subject, 17, pub)).toBeNull()
})
test('a sweep and webhook diff the same state and recognize approvals and closure', () => {
  expect(diffPull(opened.next, pull, [], 10, now).events).toEqual([])
  const change = diffPull(opened.next, { ...pull, headSha: 'c'.repeat(40) }, [], 10, now)
  expect(change.events.map((e) => e.kind)).toEqual(['pr.synchronized'])
  const approval = {
    id: 5,
    state: 'APPROVED',
    reviewer: 'reviewer',
    commitId: sha,
    official: true,
    stale: false,
    dismissed: false,
    submittedAt: now,
    updatedAt: now,
  }
  expect(diffPull(opened.next, pull, [approval], 10, now).events.map((e) => e.kind)).toEqual([
    'review.approved',
  ])
  expect(diffPull(opened.next, { ...pull, state: 'closed' }, [], 10, now).events.map((e) => e.kind)).toEqual([
    'pr.closed',
  ])
})
test('review skips stale, closed and draft heads and recognizes only genuine bot comments', async () => {
  for (const current of [
    { ...pull, draft: true },
    { ...pull, state: 'closed' },
    { ...pull, repoId: 18 },
    { ...pull, headSha: 'x' },
  ]) {
    const forge = { reader: { getPull: async () => current } } as unknown as Forge
    expect(await review(forge, env, null)).toBe('skipped')
  }
  const forge = {
    reader: { getPull: async () => pull },
    async *pages() {
      yield { user: { login: bot }, body: marker(repo.id,2,sha,pull.baseRef,pull.baseSha) }
    },
  } as unknown as Forge
  expect(await review(forge, env, null)).toBe('already reviewed')
})
test('a concurrent push prevents a stale post even if the initial SHA matched', async () => {
  let reads = 0
  const old = process.env.ALLOYIUM_KNOWLEDGE_DIR
  process.env.ALLOYIUM_KNOWLEDGE_DIR = resolve(import.meta.dir, '../knowledge')
  try {
    const forge = {
      reader: { getPull: async () => (++reads === 1 ? pull : { ...pull, headSha: 'x' }) },
      async *pages() {
        yield { user: { login: 'other' }, body: '<!-- alloyium-review:' + sha + ' -->' }
      },
      request: async (path: string) => {
        expect(path).toBe('/pulls/2.diff')
        return new Response('diff --git a/x b/x')
      },
    } as unknown as Forge
    expect(await review(forge, env, null)).toBe('superseded')
  } finally {
    if (old === undefined) delete process.env.ALLOYIUM_KNOWLEDGE_DIR
    else process.env.ALLOYIUM_KNOWLEDGE_DIR = old
  }
})
test('rules classify code without tests, conflicts, workflows and migrations', () => {
  const result = checkDiff(
    '+++ b/new.py\n+<<<<<<< HEAD\n+++ b/migrations/x.sql\n+++ b/.forgejo/workflows/job.yml\n',
  )
  expect(result.flags.length).toBe(4)
  expect(checkDiff('+++ b/new.py\n+++ b/test_new.py\n').flags).toEqual([])
})
test('model is opt-in with bounded untrusted input, no tools and inert output', async () => {
  expect(modelConfig({})).toBeNull()
  expect(() => modelConfig({ ALLOYIUM_REVIEW_MODEL: 'fixture' })).toThrow()
  const model = modelConfig({
    ALLOYIUM_REVIEW_BASE_URL: 'http://model.invalid/v1',
    ALLOYIUM_REVIEW_MODEL: 'fixture',
  })!
  const note = await modelOpinion(model, 'x'.repeat(25_000), { skill: 'how', concept: 'why' }, (async (
    url: any,
    init: any,
  ) => {
    expect(url).toBe('http://model.invalid/v1/chat/completions')
    expect(init.redirect).toBe('error')
    const req = JSON.parse(init.body)
    expect(req.tools).toBeUndefined()
    expect(JSON.parse(req.messages[1].content).patch.length).toBe(24_000)
    return Response.json({ choices: [{ message: { content: '@someone\n<img src=x>' } }] })
  }) as typeof fetch)
  expect(note).toBe('    ＠someone\n    <img src=x>')
})
