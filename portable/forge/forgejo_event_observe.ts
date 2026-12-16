// observe(repo, object) of design 3.1: read the object from the Forgejo API, compare it with the
// last observed state, and return one event for each change. The diff functions are pure, so the
// reconciler (N7) can call the same code and compute the same event ids.
import type { ApiPull, ApiRelease, ApiReview, ForgejoReader } from './forgejo_event_api.ts'
import { isoUtc, valueHash, type EventSpec, type PrBlock, type RefBlock, type ReviewBlock } from './forgejo_event_envelope.ts'
import type { Hint, HintKind } from './forgejo_event_webhook.ts'

export type ObservedReview = { state: string; dismissed: boolean }
export type ObservedPull = {
  type: 'pr'
  state: string
  draft: boolean
  merged: boolean
  headSha: string
  baseRef: string
  baseSha?: string | null
  generation?: number
  missingSince?: number
  labelsHash: string
  closedAt: string | null
  reviews: Record<string, ObservedReview>
}
export type ObservedRef = { type: 'ref'; exists: boolean; sha: string | null }
export type ObservedRelease = { type: 'release'; exists: boolean; draft: boolean; hash: string }
export type ObservedState = ObservedPull | ObservedRef | ObservedRelease

export type ObservationOutcome = 'changed' | 'unchanged' | 'not_found' | 'repo_mismatch'
export type Observation = {
  outcome: ObservationOutcome
  /** State to store; null leaves the stored state as it is. */
  next: ObservedState | null
  events: EventSpec[]
  repoFullName: string | null
}

// Review states that are submitted verdicts (design 3.5). PENDING and REQUEST_REVIEW are not events.
const REVIEW_KINDS: Readonly<Record<string, string>> = Object.freeze({
  APPROVED: 'review.approved',
  REQUEST_CHANGES: 'review.changes_requested',
  COMMENT: 'review.commented',
})

export function prBlock(pull: ApiPull, maxLabels: number): PrBlock {
  return {
    number: pull.number,
    state: pull.state,
    draft: pull.draft,
    merged: pull.merged,
    author: pull.author,
    base_ref: pull.baseRef,
    base_sha: pull.baseSha,
    head_ref: pull.headRef,
    head_sha: pull.headSha,
    merge_commit_sha: pull.mergeCommitSha,
    labels: pull.labels.slice(0, maxLabels),
  }
}

function reviewBlock(review: ApiReview): ReviewBlock {
  return {
    id: review.id,
    state: review.state as ReviewBlock['state'],
    reviewer: review.reviewer,
    commit_id: review.commitId,
    official: review.official,
    stale: review.stale,
    dismissed: review.dismissed,
  }
}

export function observedPull(pull: ApiPull, reviews: ApiReview[]): ObservedPull {
  const observed: Record<string, ObservedReview> = {}
  for (const review of reviews) {
    if (REVIEW_KINDS[review.state]) observed[String(review.id)] = { state: review.state, dismissed: review.dismissed }
  }
  return {
    type: 'pr',
    state: pull.state,
    draft: pull.draft,
    merged: pull.merged,
    headSha: pull.headSha,
    baseRef: pull.baseRef,
    baseSha: pull.baseSha,
    labelsHash: valueHash(pull.labels),
    closedAt: isoUtc(pull.closedAt),
    reviews: observed,
  }
}

type PullContext = { prev: ObservedPull | null; next: ObservedPull; pull: ApiPull; block: PrBlock; observedAt: string }

function lifecycleOpenEvents(c: PullContext): EventSpec[] {
  const updated = isoUtc(c.pull.updatedAt) ?? c.observedAt
  const events: EventSpec[] = []
  if (!c.prev) {
    const created = isoUtc(c.pull.createdAt)
    events.push({ kind: 'pr.opened', discriminator: created ?? `number:${c.pull.number}`, occurredAt: created ?? c.observedAt, pr: c.block })
    return events
  }
  if (c.prev.state !== 'open' && c.next.state === 'open') events.push({ kind: 'pr.reopened', discriminator: c.prev.closedAt ?? '', occurredAt: updated, pr: c.block })
  return events
}

function changeEvents(c: PullContext): EventSpec[] {
  if (!c.prev) return []
  const updated = isoUtc(c.pull.updatedAt) ?? c.observedAt
  const events: EventSpec[] = []
  if (c.prev.headSha !== c.next.headSha) events.push({ kind: 'pr.synchronized', discriminator: c.next.headSha, occurredAt: updated, pr: c.block })
  if (c.prev.baseRef !== c.next.baseRef || c.prev.baseSha !== c.next.baseSha) events.push({ kind: 'pr.retargeted', discriminator: `${c.next.baseRef}|${updated}`, occurredAt: updated, pr: c.block })
  if (c.prev.draft !== c.next.draft) events.push({ kind: 'pr.draft_changed', discriminator: `${valueHash(c.next.draft)}|${updated}`, occurredAt: updated, pr: c.block })
  if (c.prev.labelsHash !== c.next.labelsHash) events.push({ kind: 'pr.labels_changed', discriminator: `${c.next.labelsHash}|${updated}`, occurredAt: updated, pr: c.block })
  return events
}

function reviewEvents(c: PullContext, reviews: ApiReview[]): EventSpec[] {
  const events: EventSpec[] = []
  for (const review of [...reviews].sort((a, b) => a.id - b.id)) {
    const kind = REVIEW_KINDS[review.state]
    if (!kind) continue
    const before = c.prev?.reviews[String(review.id)]
    const block = reviewBlock(review)
    if (!before || before.state !== review.state) {
      events.push({ kind, discriminator: `${review.id}|${review.state}`, occurredAt: isoUtc(review.submittedAt) ?? c.observedAt, pr: c.block, review: block })
    }
    if (review.dismissed && !before?.dismissed) {
      events.push({ kind: 'review.dismissed', discriminator: `${review.id}|dismissed`, occurredAt: isoUtc(review.updatedAt) ?? c.observedAt, pr: c.block, review: block })
    }
  }
  return events
}

function lifecycleCloseEvents(c: PullContext): EventSpec[] {
  if (c.next.merged && !c.prev?.merged) {
    const at = isoUtc(c.pull.mergedAt)
    return [{ kind: 'pr.merged', discriminator: c.pull.mergeCommitSha ?? `merged_at:${at ?? ''}`, occurredAt: at ?? c.observedAt, pr: c.block }]
  }
  if (!c.next.merged && c.next.state === 'closed' && (!c.prev || c.prev.state === 'open')) {
    return [{ kind: 'pr.closed', discriminator: c.next.closedAt ?? '', occurredAt: c.next.closedAt ?? c.observedAt, pr: c.block }]
  }
  return []
}

/** Pure diff of one pull request. Order: open, changes, reviews, close; JetStream keeps it per subject. */
export function diffPull(prev: ObservedPull | null, pull: ApiPull, reviews: ApiReview[], maxLabels: number, observedAt: string): { next: ObservedPull; events: EventSpec[] } {
  const next = observedPull(pull, reviews)
  const c: PullContext = { prev, next, pull, block: prBlock(pull, maxLabels), observedAt }
  const events = [...lifecycleOpenEvents(c), ...changeEvents(c), ...reviewEvents(c, reviews), ...lifecycleCloseEvents(c)]
  // A new observed transition is distinct from a redelivery, even on a force push back to B.
  next.generation = (prev?.generation ?? 0) + (events.length ? 1 : 0)
  for(const event of events) if(event.kind.startsWith('pr.') && prev)
    event.discriminator += '|transition:' + next.generation
  return { next, events }
}

function refBlock(hint: Hint, sha: string | null, before: string | null): RefBlock {
  return { ref: hint.ref as string, ref_type: hint.refType as RefBlock['ref_type'], sha, before }
}

/**
 * Pure diff of one ref. The API says whether the ref exists and at which SHA; the hint kinds of the
 * coalesced deliveries only choose between `created` and `pushed` for a ref seen for the first time.
 */
export function diffRef(prev: ObservedRef | null, hint: Hint, kinds: ReadonlySet<HintKind>, sha: string | null, observedAt: string): { next: ObservedRef | null; events: EventSpec[] } {
  const ref = hint.ref as string
  if (sha === null) {
    const wasPresent = prev ? prev.exists : kinds.has('delete')
    if (!wasPresent) return { next: null, events: [] }
    const last = prev?.sha ?? null
    return { next: { type: 'ref', exists: false, sha: last }, events: [{ kind: 'ref.deleted', discriminator: `${ref}|${last ?? ''}`, occurredAt: observedAt, ref: refBlock(hint, null, last) }] }
  }
  if (prev?.exists && prev.sha === sha) return { next: null, events: [] }
  const next: ObservedRef = { type: 'ref', exists: true, sha }
  const kind = kinds.has('create') && !prev?.exists ? 'ref.created' : 'ref.pushed'
  const before = prev?.exists ? prev.sha : null
  return { next, events: [{ kind, discriminator: `${ref}|${sha}`, occurredAt: observedAt, ref: refBlock(hint, sha, before) }] }
}

/** Pure diff of one release. A draft is not published; a change of tag, draft or prerelease is an update. */
export function diffRelease(prev: ObservedRelease | null, releaseId: number, release: ApiRelease | null, observedAt: string): { next: ObservedRelease | null; events: EventSpec[] } {
  if (!release) {
    if (!prev?.exists) return { next: null, events: [] }
    return { next: { ...prev, exists: false }, events: [{ kind: 'release.deleted', discriminator: `${releaseId}`, occurredAt: observedAt }] }
  }
  const hash = valueHash({ tag: release.tag, draft: release.draft, prerelease: release.prerelease })
  const next: ObservedRelease = { type: 'release', exists: true, draft: release.draft, hash }
  const block = { id: release.id, tag: release.tag, draft: release.draft, prerelease: release.prerelease }
  if (!release.draft && (!prev?.exists || prev.draft)) {
    const published = isoUtc(release.publishedAt)
    return { next, events: [{ kind: 'release.published', discriminator: `${releaseId}|${published ?? ''}`, occurredAt: published ?? observedAt, release: block }] }
  }
  if (prev?.exists && prev.hash !== hash) return { next, events: [{ kind: 'release.updated', discriminator: `${releaseId}|${hash}`, occurredAt: observedAt, release: block }] }
  return { next: prev?.exists ? null : next, events: [] }
}

export type ObserveInput = {
  hint: Hint
  kinds: ReadonlySet<HintKind>
  prev: ObservedState | null
  reader: ForgejoReader
  maxLabels: number
  observedAt: string
}

function outcomeOf(events: EventSpec[], next: ObservedState | null): ObservationOutcome {
  return events.length || next ? 'changed' : 'unchanged'
}

async function observePull(input: ObserveInput): Promise<Observation> {
  const { hint, reader } = input
  const pull = await reader.getPull(hint.repo.owner, hint.repo.name, hint.number as number)
  if (!pull) return { outcome: 'not_found', next: null, events: [], repoFullName: null }
  if (pull.repoId !== hint.repo.id) return { outcome: 'repo_mismatch', next: null, events: [], repoFullName: null }
  const reviews = await reader.listReviews(hint.repo.owner, hint.repo.name, pull.number)
  const prev = input.prev?.type === 'pr' ? input.prev : null
  const { next, events } = diffPull(prev, pull, reviews, input.maxLabels, input.observedAt)
  const unchanged = prev !== null && JSON.stringify(prev) === JSON.stringify(next)
  return { outcome: events.length ? 'changed' : 'unchanged', next: unchanged ? null : next, events, repoFullName: pull.repoFullName || null }
}

const noEvent = (outcome: ObservationOutcome): Observation => ({ outcome, next: null, events: [], repoFullName: null })

/**
 * The repository behind the hint's owner/name must have the hint's id. Ref and release reads carry no
 * repository id, so without this check a forged body could publish one repository's data under another
 * repository's id and take the content-key id of a later real event (the pull path checks base.repo_id).
 */
async function verifiedRepoName(input: ObserveInput): Promise<string | Observation> {
  const repo = await input.reader.getRepo(input.hint.repo.owner, input.hint.repo.name)
  if (!repo) return noEvent('not_found')
  if (repo.id !== input.hint.repo.id) return noEvent('repo_mismatch')
  return repo.fullName
}

async function observeRef(input: ObserveInput): Promise<Observation> {
  const repoFullName = await verifiedRepoName(input)
  if (typeof repoFullName !== 'string') return repoFullName
  const { hint, reader } = input
  const name = (hint.ref as string).replace(/^refs\/(heads|tags)\//, '')
  const sha = hint.refType === 'tag' ? await reader.getTagSha(hint.repo.owner, hint.repo.name, name) : await reader.getBranchSha(hint.repo.owner, hint.repo.name, name)
  const prev = input.prev?.type === 'ref' ? input.prev : null
  const diff = diffRef(prev, hint, input.kinds, sha, input.observedAt)
  return { outcome: outcomeOf(diff.events, diff.next), next: diff.next, events: diff.events, repoFullName }
}

async function observeRelease(input: ObserveInput): Promise<Observation> {
  const repoFullName = await verifiedRepoName(input)
  if (typeof repoFullName !== 'string') return repoFullName
  const { hint, reader } = input
  const release = await reader.getRelease(hint.repo.owner, hint.repo.name, hint.releaseId as number)
  const prev = input.prev?.type === 'release' ? input.prev : null
  const diff = diffRelease(prev, hint.releaseId as number, release, input.observedAt)
  if (!release && !prev) return noEvent('not_found')
  return { outcome: outcomeOf(diff.events, diff.next), next: diff.next, events: diff.events, repoFullName }
}

/** Read the object of a hint from the API and diff it against the stored state. API faults propagate. */
export async function observeHint(input: ObserveInput): Promise<Observation> {
  if (input.hint.kind === 'pr') return observePull(input)
  if (input.hint.kind === 'release') return observeRelease(input)
  return observeRef(input)
}
