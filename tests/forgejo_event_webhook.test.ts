import { describe, expect, test } from 'bun:test'
import {
  classifyDelivery,
  computeForgejoSignature,
  fullRefName,
  readBoundedBody,
  readDeliveryId,
  readEventHeaders,
  readRepo,
  readSignature,
  repoObserved,
  signatureMatches,
} from '../src/forgejo/forgejo_event_webhook.ts'

const enc = new TextEncoder()
const SECRET = enc.encode('current-secret')
const NEXT = enc.encode('next-secret')
const BODY = enc.encode('{"x":1}')

function headers(values: Record<string, string>): Headers {
  return new Headers(values)
}

describe('signature headers', () => {
  test('reads the X-Forgejo-Signature hex form', () => {
    const hex = computeForgejoSignature(SECRET, BODY)
    expect(readSignature(headers({ 'X-Forgejo-Signature': hex }))).toEqual({ ok: true, hex })
  })

  test('reads the X-Hub-Signature-256 sha256= form when the hex headers are absent', () => {
    const hex = computeForgejoSignature(SECRET, BODY)
    expect(readSignature(headers({ 'X-Hub-Signature-256': `sha256=${hex}` }))).toEqual({ ok: true, hex })
  })

  test('a missing signature and an empty one are both missing', () => {
    expect(readSignature(headers({}))).toEqual({ ok: false, reason: 'missing_signature' })
    expect(readSignature(headers({ 'X-Forgejo-Signature': '' }))).toEqual({ ok: false, reason: 'missing_signature' })
  })

  test('a malformed signature is refused before any HMAC', () => {
    expect(readSignature(headers({ 'X-Forgejo-Signature': 'zz' }))).toEqual({ ok: false, reason: 'bad_signature_format' })
    expect(readSignature(headers({ 'X-Hub-Signature-256': `sha1=${'a'.repeat(64)}` }))).toEqual({ ok: false, reason: 'bad_signature_format' })
  })
})

describe('HMAC compare', () => {
  test('matches the current secret and the next secret', () => {
    expect(signatureMatches(BODY, computeForgejoSignature(SECRET, BODY), [SECRET, NEXT])).toBe(true)
    expect(signatureMatches(BODY, computeForgejoSignature(NEXT, BODY), [SECRET, NEXT])).toBe(true)
  })

  test('refuses a wrong secret, a changed body and an empty secret list', () => {
    const good = computeForgejoSignature(SECRET, BODY)
    expect(signatureMatches(BODY, computeForgejoSignature(enc.encode('other'), BODY), [SECRET])).toBe(false)
    expect(signatureMatches(enc.encode('{"x":2}'), good, [SECRET])).toBe(false)
    expect(signatureMatches(BODY, good, [])).toBe(false)
  })
})

describe('delivery and event headers', () => {
  test('delivery must be a UUID', () => {
    expect(readDeliveryId(headers({ 'X-Forgejo-Delivery': '5C0CFA7F-0000-4000-8000-000000000001' }))).toBe('5c0cfa7f-0000-4000-8000-000000000001')
    expect(readDeliveryId(headers({ 'X-Forgejo-Delivery': 'delivery-1' }))).toBeNull()
    expect(readDeliveryId(headers({}))).toBeNull()
  })

  test('event type prefers the fine type and falls back to the coarse event', () => {
    expect(readEventHeaders(headers({ 'X-Forgejo-Event': 'pull_request_approved', 'X-Forgejo-Event-Type': 'pull_request_review_approved' })))
      .toEqual({ event: 'pull_request_approved', eventType: 'pull_request_review_approved' })
    expect(readEventHeaders(headers({ 'X-Gitea-Event': 'push' }))).toEqual({ event: 'push', eventType: 'push' })
    expect(readEventHeaders(headers({ 'X-Forgejo-Event-Type': 'bad type!' }))).toBeNull()
  })
})

describe('bounded body', () => {
  test('reads a body under the limit', async () => {
    const res = await readBoundedBody(new Request('http://x/', { method: 'POST', body: BODY }), 1024, 1000)
    expect(res.ok && new TextDecoder().decode(res.body)).toBe('{"x":1}')
  })

  test('refuses a declared length over the limit without reading', async () => {
    // The body never ends: only the declared-length check can answer 413 before the deadline.
    const stream = new ReadableStream<Uint8Array>({ start(controller) { controller.enqueue(new Uint8Array(1)) } })
    const req = new Request('http://x/', { method: 'POST', body: stream, headers: { 'content-length': '2048' } })
    expect(await readBoundedBody(req, 1024, 50)).toEqual({ ok: false, status: 413, reason: 'body_too_large' })
  })

  test('refuses a streamed body over the limit', async () => {
    const stream = new ReadableStream<Uint8Array>({
      start(controller) {
        for (let i = 0; i < 4; i++) controller.enqueue(new Uint8Array(512))
        controller.close()
      },
    })
    const req = new Request('http://x/', { method: 'POST', body: stream })
    expect(await readBoundedBody(req, 1024, 1000)).toEqual({ ok: false, status: 413, reason: 'body_too_large' })
  })

  test('a body that does not end in time is answered 408', async () => {
    const stream = new ReadableStream<Uint8Array>({ start(controller) { controller.enqueue(new Uint8Array(1)) } })
    const req = new Request('http://x/', { method: 'POST', body: stream })
    expect(await readBoundedBody(req, 1024, 20)).toEqual({ ok: false, status: 408, reason: 'body_timeout' })
  })
})

const REPO = { id: 7, full_name: 'sample-owner/alloyium', name: 'alloyium' }

describe('classifyDelivery', () => {
  test('pull request types give a pr hint', () => {
    for (const type of ['pull_request', 'pull_request_sync', 'pull_request_label', 'pull_request_review_approved', 'pull_request_review_rejected']) {
      const c = classifyDelivery(type, { action: 'x', number: 825, pull_request: { number: 825 }, repository: REPO })
      expect(c).toEqual({ ok: true, hint: { kind: 'pr', repo: { id: 7, owner: 'sample-owner', name: 'alloyium', fullName: 'sample-owner/alloyium' }, object: 'pr:825', number: 825 } })
    }
  })

  test('push, create, delete give ref hints with a full ref name', () => {
    expect(classifyDelivery('push', { ref: 'refs/heads/feat/x', repository: REPO })).toMatchObject({ ok: true, hint: { kind: 'push', object: 'ref:refs/heads/feat/x', refType: 'branch' } })
    expect(classifyDelivery('create', { ref: 'refs/tags/v1', ref_type: 'tag', repository: REPO })).toMatchObject({ ok: true, hint: { kind: 'create', object: 'ref:refs/tags/v1', refType: 'tag' } })
    expect(classifyDelivery('delete', { ref: 'feat/x', ref_type: 'branch', repository: REPO })).toMatchObject({ ok: true, hint: { kind: 'delete', object: 'ref:refs/heads/feat/x' } })
  })

  test('release gives a release hint', () => {
    expect(classifyDelivery('release', { action: 'published', release: { id: 31 }, repository: REPO })).toMatchObject({ ok: true, hint: { kind: 'release', object: 'release:31', releaseId: 31 } })
  })

  test('an unknown event type is refused as unknown', () => {
    expect(classifyDelivery('issue_comment', { repository: REPO })).toEqual({ ok: false, reason: 'unknown_event_type' })
    expect(classifyDelivery('package', { repository: REPO })).toEqual({ ok: false, reason: 'unknown_event_type' })
  })

  test('a payload without the ids it needs is malformed', () => {
    expect(classifyDelivery('pull_request', { repository: REPO })).toEqual({ ok: false, reason: 'malformed_payload' })
    expect(classifyDelivery('pull_request', { number: 1 })).toEqual({ ok: false, reason: 'malformed_payload' })
    expect(classifyDelivery('pull_request', { number: 1, repository: { id: 7, full_name: 'a/b/c' } })).toEqual({ ok: false, reason: 'malformed_payload' })
    expect(classifyDelivery('push', { ref: 'refs/heads/../x', repository: REPO })).toEqual({ ok: false, reason: 'malformed_payload' })
    expect(classifyDelivery('release', { release: {}, repository: REPO })).toEqual({ ok: false, reason: 'malformed_payload' })
    expect(classifyDelivery('push', [])).toEqual({ ok: false, reason: 'malformed_payload' })
  })

  test('fullRefName refuses an unsafe ref', () => {
    expect(fullRefName('a b', 'branch')).toBeNull()
    expect(fullRefName('x', 'note')).toBeNull()
    expect(fullRefName('refs/heads/./x', 'branch')).toBeNull()
    expect(fullRefName('refs/heads//x', 'branch')).toBeNull()
    expect(fullRefName('refs/heads/.hidden', 'branch')).toBeNull()
  })

  test('owner and repository names follow the Forgejo rules; dot segments and slashes are refused', () => {
    const repo = (full_name: string) => readRepo({ repository: { id: 5, full_name } })
    for (const bad of ['sample-owner/..', 'sample-owner/.', '../x', './x', 'sample-owner/a..b', 'sample-owner/-', 'a/b/c', '/x', 'x/', '', 'a b/c', 'sample-owner/%2e%2e', '.sample-owner/x']) {
      expect(repo(bad)).toBeNull()
    }
    for (const good of ['sample-owner/alloyium', 'sample-org/site', 'sample-owner/.profile', 'example-team/x_y.z']) {
      expect(repo(good)?.fullName).toBe(good)
    }
    expect(classifyDelivery('pull_request', { number: 1, repository: { id: 5, full_name: 'sample-owner/..' } })).toEqual({ ok: false, reason: 'malformed_payload' })
  })
})

describe('repo filter', () => {
  const filter = { observeOrgs: ['sample-owner', 'sample-org'], repoAllow: ['examplepartner/site'], repoDeny: ['sample-owner/secret-repo', 'sample-org/*'] }

  test('observes an org in sdlc.observe_orgs, without case', () => {
    expect(repoObserved({ owner: 'Sample-Owner', fullName: 'Sample-Owner/alloyium' }, filter)).toBe(true)
  })

  test('the allow list adds one repository', () => {
    expect(repoObserved({ owner: 'examplepartner', fullName: 'examplepartner/site' }, filter)).toBe(true)
    expect(repoObserved({ owner: 'examplepartner', fullName: 'examplepartner/other' }, filter)).toBe(false)
  })

  test('the deny list wins, for one repository and for an owner pattern', () => {
    expect(repoObserved({ owner: 'sample-owner', fullName: 'sample-owner/secret-repo' }, filter)).toBe(false)
    expect(repoObserved({ owner: 'sample-org', fullName: 'sample-org/x' }, filter)).toBe(false)
  })

  test('an empty configuration observes nothing', () => {
    expect(repoObserved({ owner: 'sample-owner', fullName: 'sample-owner/x' }, { observeOrgs: [], repoAllow: [], repoDeny: [] })).toBe(false)
  })
})
