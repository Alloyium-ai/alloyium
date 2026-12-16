import { describe, expect, test } from 'bun:test'
import type { ApiPull, ApiRelease, ApiReview, ForgejoReader } from '../src/forgejo/forgejo_event_api.ts'
import { diffPull, diffRef, diffRelease, observeHint, observedPull } from '../src/forgejo/forgejo_event_observe.ts'
import type { Hint } from '../src/forgejo/forgejo_event_webhook.ts'

const AT = '2026-11-10T04:00:00Z'

function pull(overrides: Partial<ApiPull> = {}): ApiPull {
  return {
    number: 825,
    repoId: 123,
    repoFullName: 'sample-owner/alloyium',
    state: 'open',
    draft: false,
    merged: false,
    author: 'agent-developer',
    baseRef: 'release-01.11.05a',
    baseSha: 'b'.repeat(40),
    headRef: 'feat/x',
    headSha: 'a'.repeat(40),
    mergeCommitSha: null,
    labels: ['foundation'],
    createdAt: '2026-11-09T22:00:00-05:00',
    updatedAt: '2026-11-09T22:30:00-05:00',
    closedAt: null,
    mergedAt: null,
    ...overrides,
  }
}

function review(overrides: Partial<ApiReview> = {}): ApiReview {
  return { id: 8466, state: 'APPROVED', reviewer: 'agent-code-reviewer', commitId: 'a'.repeat(40), official: true, stale: false, dismissed: false, submittedAt: '2026-11-09T23:00:00-05:00', updatedAt: null, ...overrides }
}

const kinds = (events: { kind: string }[]) => events.map((e) => e.kind)

describe('diffPull', () => {
  test('first observation of an open pull request is pr.opened, keyed by created_at', () => {
    const { events } = diffPull(null, pull(), [], 20, AT)
    expect(kinds(events)).toEqual(['pr.opened'])
    expect(events[0]).toMatchObject({ discriminator: '2026-11-10T03:00:00Z', occurredAt: '2026-11-10T03:00:00Z', pr: { number: 825, head_sha: 'a'.repeat(40), labels: ['foundation'] } })
  })

  test('no change gives no event', () => {
    const prev = observedPull(pull(), [review()])
    expect(diffPull(prev, pull(), [review()], 20, AT).events).toEqual([])
  })

  test('a new head is pr.synchronized keyed by the new head SHA', () => {
    const prev = observedPull(pull(), [])
    const { events } = diffPull(prev, pull({ headSha: 'c'.repeat(40) }), [], 20, AT)
    expect(events.map((e) => [e.kind, e.discriminator])).toEqual([['pr.synchronized', 'c'.repeat(40)]])
  })

  test('retarget, draft and labels changes each give one event', () => {
    const prev = observedPull(pull(), [])
    const { events } = diffPull(prev, pull({ baseRef: 'release-01.11.10a', draft: true, labels: ['foundation', 'ready'] }), [], 20, AT)
    expect(kinds(events)).toEqual(['pr.retargeted', 'pr.draft_changed', 'pr.labels_changed'])
    expect(events[0].discriminator).toBe('release-01.11.10a|2026-11-10T03:30:00Z')
  })

  test('merge is pr.merged keyed by the merge commit; a plain close is pr.closed', () => {
    const prev = observedPull(pull(), [])
    const merged = diffPull(prev, pull({ state: 'closed', merged: true, mergeCommitSha: 'd'.repeat(40), mergedAt: '2026-11-10T05:00:00Z' }), [], 20, AT)
    expect(merged.events.map((e) => [e.kind, e.discriminator])).toEqual([['pr.merged', 'd'.repeat(40)]])
    const closed = diffPull(prev, pull({ state: 'closed', closedAt: '2026-11-10T05:00:00Z' }), [], 20, AT)
    expect(closed.events.map((e) => [e.kind, e.discriminator])).toEqual([['pr.closed', '2026-11-10T05:00:00Z']])
  })

  test('reopen is keyed by the previous closed_at', () => {
    const prev = observedPull(pull({ state: 'closed', closedAt: '2026-11-10T05:00:00Z' }), [])
    const { events } = diffPull(prev, pull(), [], 20, AT)
    expect(events.map((e) => [e.kind, e.discriminator])).toEqual([['pr.reopened', '2026-11-10T05:00:00Z']])
  })

  test('a new submitted review is one event with its id and commit; PENDING is not an event', () => {
    const prev = observedPull(pull(), [])
    const { events } = diffPull(prev, pull(), [review(), review({ id: 8467, state: 'REQUEST_CHANGES' }), review({ id: 8468, state: 'PENDING' })], 20, AT)
    expect(events.map((e) => [e.kind, e.discriminator])).toEqual([['review.approved', '8466|APPROVED'], ['review.changes_requested', '8467|REQUEST_CHANGES']])
    expect(events[0].review).toEqual({ id: 8466, state: 'APPROVED', reviewer: 'agent-code-reviewer', commit_id: 'a'.repeat(40), official: true, stale: false, dismissed: false })
  })

  test('a dismissal is review.dismissed once', () => {
    const prev = observedPull(pull(), [review()])
    const first = diffPull(prev, pull(), [review({ dismissed: true })], 20, AT)
    expect(kinds(first.events)).toEqual(['review.dismissed'])
    expect(diffPull(first.next, pull(), [review({ dismissed: true })], 20, AT).events).toEqual([])
  })

  test('labels in the envelope are capped', () => {
    const { events } = diffPull(null, pull({ labels: ['a', 'b', 'c'] }), [], 2, AT)
    expect(events[0].pr?.labels).toEqual(['a', 'b'])
  })

  test('the same facts give the same discriminators on a second, independent observer', () => {
    const a = diffPull(null, pull({ state: 'closed', merged: true, mergeCommitSha: 'd'.repeat(40) }), [review()], 20, AT)
    const b = diffPull(null, pull({ state: 'closed', merged: true, mergeCommitSha: 'd'.repeat(40) }), [review()], 20, '2026-11-11T00:00:00Z')
    expect(a.events.map((e) => [e.kind, e.discriminator])).toEqual(b.events.map((e) => [e.kind, e.discriminator]))
  })
})

const REF_HINT: Hint = { kind: 'push', repo: { id: 123, owner: 'sample-owner', name: 'alloyium', fullName: 'sample-owner/alloyium' }, object: 'ref:refs/heads/feat/x', ref: 'refs/heads/feat/x', refType: 'branch' }

describe('diffRef', () => {
  test('a new SHA is ref.pushed with the previous SHA as before', () => {
    const { events, next } = diffRef({ type: 'ref', exists: true, sha: '1'.repeat(40) }, REF_HINT, new Set(['push']), '2'.repeat(40), AT)
    expect(events).toEqual([{ kind: 'ref.pushed', discriminator: `refs/heads/feat/x|${'2'.repeat(40)}`, occurredAt: AT, ref: { ref: 'refs/heads/feat/x', ref_type: 'branch', sha: '2'.repeat(40), before: '1'.repeat(40) } }])
    expect(next).toEqual({ type: 'ref', exists: true, sha: '2'.repeat(40) })
  })

  test('the same SHA again is no event', () => {
    expect(diffRef({ type: 'ref', exists: true, sha: '2'.repeat(40) }, REF_HINT, new Set(['push']), '2'.repeat(40), AT).events).toEqual([])
  })

  test('a create hint for an unseen ref is ref.created', () => {
    expect(kinds(diffRef(null, REF_HINT, new Set(['create', 'push']), '2'.repeat(40), AT).events)).toEqual(['ref.created'])
  })

  test('an absent ref is ref.deleted when it existed or a delete hint names it', () => {
    expect(kinds(diffRef({ type: 'ref', exists: true, sha: '2'.repeat(40) }, REF_HINT, new Set(['push']), null, AT).events)).toEqual(['ref.deleted'])
    expect(kinds(diffRef(null, REF_HINT, new Set(['delete']), null, AT).events)).toEqual(['ref.deleted'])
    expect(diffRef(null, REF_HINT, new Set(['push']), null, AT).events).toEqual([])
  })
})

describe('diffRelease', () => {
  const release = { id: 4, tag: 'v1.0.0', draft: false, prerelease: false, publishedAt: '2026-11-10T01:00:00Z', createdAt: null }

  test('a published release is release.published; a draft is not', () => {
    expect(kinds(diffRelease(null, 4, release, AT).events)).toEqual(['release.published'])
    const draft = diffRelease(null, 4, { ...release, draft: true }, AT)
    expect(draft.events).toEqual([])
    expect(kinds(diffRelease(draft.next, 4, release, AT).events)).toEqual(['release.published'])
  })

  test('a change is release.updated and a missing release is release.deleted', () => {
    const first = diffRelease(null, 4, release, AT)
    expect(kinds(diffRelease(first.next, 4, { ...release, prerelease: true }, AT).events)).toEqual(['release.updated'])
    expect(diffRelease(first.next, 4, release, AT).events).toEqual([])
    expect(kinds(diffRelease(first.next, 4, null, AT).events)).toEqual(['release.deleted'])
  })
})

describe('repository identity', () => {
  function reader(apiRepoId: number, reads: string[]): ForgejoReader {
    return {
      getRepo: async (o, r) => { reads.push(`repo ${o}/${r}`); return { id: apiRepoId, fullName: `${o}/${r}` } },
      getPull: async () => null,
      listReviews: async () => [],
      getBranchSha: async (_o, _r, b) => { reads.push(`branch ${b}`); return 'f'.repeat(40) },
      getTagSha: async (_o, _r, t) => { reads.push(`tag ${t}`); return 'e'.repeat(40) },
      getRelease: async (_o, _r, id): Promise<ApiRelease | null> => { reads.push(`release ${id}`); return { id, tag: 'v1', draft: false, prerelease: false, publishedAt: AT, createdAt: null } },
    }
  }
  const repo = { id: 999, owner: 'other', name: 'repo', fullName: 'other/repo' }
  const hints: Hint[] = [
    { kind: 'push', repo, object: 'ref:refs/heads/main', ref: 'refs/heads/main', refType: 'branch' },
    { kind: 'create', repo, object: 'ref:refs/tags/v1', ref: 'refs/tags/v1', refType: 'tag' },
    { kind: 'delete', repo, object: 'ref:refs/heads/gone', ref: 'refs/heads/gone', refType: 'branch' },
    { kind: 'release', repo, object: 'release:7', releaseId: 7 },
  ]

  test('a hint whose repository id differs from the API is repo_mismatch: no read of the object, no event, no state', async () => {
    for (const hint of hints) {
      const reads: string[] = []
      const obs = await observeHint({ hint, kinds: new Set([hint.kind]), prev: null, reader: reader(123, reads), maxLabels: 20, observedAt: AT })
      expect(obs).toEqual({ outcome: 'repo_mismatch', next: null, events: [], repoFullName: null })
      expect(reads).toEqual(['repo other/repo'])
    }
  })

  test('a matching id observes the object and names the repository from the API', async () => {
    const reads: string[] = []
    const obs = await observeHint({ hint: hints[0], kinds: new Set(['push']), prev: null, reader: reader(999, reads), maxLabels: 20, observedAt: AT })
    expect(obs.outcome).toBe('changed')
    expect(obs.repoFullName).toBe('other/repo')
    expect(reads).toEqual(['repo other/repo', 'branch main'])
  })
})
