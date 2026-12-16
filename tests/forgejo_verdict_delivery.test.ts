// verdict delivery to the originating agent, through the production entry point
// (handleVerdictEvent) with the real trust rule, the real Forgejo reread rule and isolated
// durable stores. The review consumer's dispatch path is asserted unchanged alongside.
import { describe, expect, test } from 'bun:test'
import {
  changesRequestedEnvelope, approvalEnvelope, CODE_REVIEWER_LOGIN, FakeRedis, HEAD_SHA,
  verdictHarness, verdictSettingsFixture,
} from './_forgejo_event_consumer_fixtures.ts'
import { handleVerdictEvent } from '../src/forgejo/forgejo_verdict_handler.ts'
import {
  bindingKey, intentKey, terminalBlockerKey, transportMessageId, unboundBlockerKey,
  VerdictBindings, VerdictIntents, verdictBody,
  type VerdictIntent,
} from '../src/forgejo/forgejo_verdict_delivery.ts'
import { parsePrEvent, triggerSkip, TRIGGER_EVENT_TYPES, VERDICT_EVENT_TYPES } from '../src/forgejo/forgejo_review_trigger.ts'
import { filterSubjects, verdictFilterSubjects } from '../src/forgejo/forgejo_event_consumer_jetstream.ts'

const REPO = 'example-team/oneshot-sandbox'
const OTHER_PR = 8

const APPROVED_INTENT: VerdictIntent = { environment: 'dev', repo: REPO, pr: 7, reviewId: 9, head: HEAD_SHA, verdict: 'APPROVED', revision: 1 }
const CHANGES_INTENT: VerdictIntent = { environment: 'dev', repo: REPO, pr: 7, reviewId: 11, head: HEAD_SHA, verdict: 'REQUEST_CHANGES', revision: 1 }

async function registerOwner(harness: Awaited<ReturnType<typeof verdictHarness>>, over: { pr?: number, originAgentId?: string, ticket?: string | null } = {}) {
  return harness.deps.bindings.register('dev', {
    repo: REPO,
    pr: over.pr ?? 7,
    originAgentId: over.originAgentId ?? 'agent-origin-dev',
    ticket: over.ticket === undefined ? '14643' : over.ticket,
    source: 'manual',
    actor: 'agent-origin-dev',
  })
}

describe('the headline behavior: two PRs, one shared Forgejo login, two enrolled owners', () => {
  test('delivers a security change request without admitting a new review job', async () => {
    const h = await verdictHarness()
    await registerOwner(h)
    const settings = verdictSettingsFixture()
    settings.scope = { ...settings.scope, securityAuditorLogin: 'security-auditor' }
    h.forgejo.reviewState = { state: 'REQUEST_CHANGES', login: 'security-auditor', commitId: HEAD_SHA, stale: false, dismissed: false }
    const message = await h.message(changesRequestedEnvelope({ reviewer: 'security-auditor' }))
    expect(await handleVerdictEvent(message, 1, settings, h.deps)).toEqual({ action: 'ack', code: 'verdict_sent' })
    expect(h.sender.sends).toHaveLength(1)
  })
  test('a verdict outside the notification canary produces no owner message or blocker', async () => {
    const h = await verdictHarness()
    const outcome = await handleVerdictEvent(await h.message(changesRequestedEnvelope()), 1,
      verdictSettingsFixture({ repos: ['other/canary'] }), h.deps)
    expect(outcome.code).toBe('verdict_repo_not_enrolled')
    expect(h.sender.sends).toHaveLength(0)
    expect(h.redis.strings.size).toBe(0)
  })
  test('each owner gets only their own exact-head native review once, including REQUEST_CHANGES', async () => {
    const h = await verdictHarness()
    expect(await registerOwner(h, { originAgentId: 'agent-alpha' })).toBe('registered')
    expect(await registerOwner(h, { pr: OTHER_PR, originAgentId: 'agent-beta' })).toBe('registered')
    // One shared Forgejo login reviews both PRs (the fixture's code-reviewer login).
    h.forgejo.reviewState = { state: 'REQUEST_CHANGES', login: CODE_REVIEWER_LOGIN, commitId: HEAD_SHA, stale: false, dismissed: false }

    const pr7 = await h.message(changesRequestedEnvelope())
    const out7 = await handleVerdictEvent(pr7, 1, verdictSettingsFixture(), h.deps)
    expect(out7).toEqual({ action: 'ack', code: 'verdict_sent' })

    h.forgejo.pullState = { state: 'open', draft: false, merged: false, head: HEAD_SHA, base: 'release-01.12.06a' }
    const pr8 = await h.message(changesRequestedEnvelope({ id: 12 }, { number: OTHER_PR }))
    const out8 = await handleVerdictEvent(pr8, 1, verdictSettingsFixture(), h.deps)
    expect(out8).toEqual({ action: 'ack', code: 'verdict_sent' })

    // Exactly one message per owner, each to their own agent, each about their own PR.
    expect(h.sender.sends).toHaveLength(2)
    expect(h.sender.sends[0].to).toBe('agent-alpha')
    expect(h.sender.sends[0].body).toContain(`${REPO}#7`)
    expect(h.sender.sends[0].body).toContain('REQUEST_CHANGES')
    expect(h.sender.sends[1].to).toBe('agent-beta')
    expect(h.sender.sends[1].body).toContain(`${REPO}#${OTHER_PR}`)

    // Redelivery of both: no second message (the receipt is durable).
    expect(await handleVerdictEvent(pr7, 2, verdictSettingsFixture(), h.deps)).toEqual({ action: 'ack', code: 'verdict_duplicate' })
    expect(await handleVerdictEvent(pr8, 2, verdictSettingsFixture(), h.deps)).toEqual({ action: 'ack', code: 'verdict_duplicate' })
    expect(h.sender.sends).toHaveLength(2)
  })

  test('an approval at the head is delivered to the bound owner with the verdict and ticket', async () => {
    const h = await verdictHarness()
    await registerOwner(h)
    h.forgejo.reviewState = { state: 'APPROVED', login: CODE_REVIEWER_LOGIN, commitId: HEAD_SHA, stale: false, dismissed: false }
    const msg = await h.message(approvalEnvelope())
    expect(await handleVerdictEvent(msg, 1, verdictSettingsFixture(), h.deps)).toEqual({ action: 'ack', code: 'verdict_sent' })
    expect(h.sender.sends).toHaveLength(1)
    const body = h.sender.sends[0].body
    expect(body).toContain('APPROVED')
    expect(body).toContain(`${REPO}#7`)
    expect(body).toContain(HEAD_SHA)
    expect(body).toContain('review 9')
    expect(body).toContain('ticket #14643')
    expect(body).toContain('https://forgejo.test')
  })
})

describe('ownership is never guessed', () => {
  test('an unbound PR produces a visible durable blocker and no delivery', async () => {
    const h = await verdictHarness()
    const msg = await h.message(changesRequestedEnvelope())
    expect(await handleVerdictEvent(msg, 1, verdictSettingsFixture(), h.deps)).toMatchObject({ action: 'nak', code: 'owner_unbound' })
    expect(h.sender.sends).toHaveLength(0)
    const blocker = await h.deps.intents.read(unboundBlockerKey('dev', REPO, 7))
    expect(blocker?.kind).toBe('owner_unbound')
    await registerOwner(h)
    expect(await h.deps.intents.read(unboundBlockerKey('dev', REPO, 7))).toBeNull()
    expect(await handleVerdictEvent(msg, 2, verdictSettingsFixture(), h.deps)).toEqual({ action: 'ack', code: 'verdict_sent' })
    expect(h.sender.sends).toHaveLength(1)
  })

  test('a conflicting owner produces a visible durable blocker and no delivery', async () => {
    const h = await verdictHarness()
    await registerOwner(h, { originAgentId: 'agent-alpha' })
    expect(await registerOwner(h, { originAgentId: 'agent-beta' })).toBe('conflict')
    const msg = await h.message(changesRequestedEnvelope())
    expect(await handleVerdictEvent(msg, 1, verdictSettingsFixture(), h.deps)).toEqual({ action: 'ack', code: 'owner_conflict' })
    expect(h.sender.sends).toHaveLength(0)
    const blocker = await h.deps.intents.read(unboundBlockerKey('dev', REPO, 7))
    expect(blocker?.kind).toBe('owner_conflict')
  })

  test('a permanently missing owner stops at the configured delivery limit', async () => {
    const h = await verdictHarness()
    const settings = verdictSettingsFixture()
    const message = await h.message(changesRequestedEnvelope())
    expect(await handleVerdictEvent(message, settings.maxDeliver, settings, h.deps))
      .toEqual({ action: 'term', code: 'owner_unbound' })
    const blocker = await h.deps.intents.read(unboundBlockerKey('dev', REPO, 7))
    expect(blocker?.detail).toContain(HEAD_SHA)
    expect(h.sender.sends).toHaveLength(0)
  })

  test('a same-owner re-registration is a true no-op: no revision bump, no history, no redelivery', async () => {
    const h = await verdictHarness()
    await registerOwner(h)
    // The first verdict is delivered under binding revision 1...
    await handleVerdictEvent(await h.message(changesRequestedEnvelope()), 1, verdictSettingsFixture(), h.deps)
    expect(h.sender.sends).toHaveLength(1)
    // ...then the same owner re-registers with different provenance: identical provenance is a
    // true no-op — the revision never moves (the revision is part of the intent identity, so a
    // bump would redeliver the same verdict) and no history entry is written.
    expect(await registerOwner(h, { ticket: '14700' })).toBe('duplicate')
    const resolved = await h.deps.bindings.resolve('dev', REPO, 7)
    expect(resolved?.kind === 'binding' && resolved.record.binding.revision).toBe(1)
    expect(resolved?.kind === 'binding' && resolved.record.history).toHaveLength(0)
    // ...and the same verdict at the same binding revision is the SAME intent: deduped, never sent twice.
    const out = await handleVerdictEvent(await h.message(changesRequestedEnvelope()), 1, verdictSettingsFixture(), h.deps)
    expect(out).toEqual({ action: 'ack', code: 'verdict_duplicate' })
    expect(h.sender.sends).toHaveLength(1)
    const second = await h.deps.bindings.resolve('dev', REPO, 7)
    expect(second?.kind === 'binding' && second.record.receipts).toHaveLength(1)
  })

  test('concurrent competing registrations resolve atomically to exactly one winner', async () => {
    const h = await verdictHarness()
    // Two owners register the same PR at the same instant: the atomic claim decides, exactly one
    // wins, the loser is a durable conflict — never a lost-update or a guessed delivery.
    const outcomes = await Promise.all([
      registerOwner(h, { originAgentId: 'agent-alpha' }),
      registerOwner(h, { originAgentId: 'agent-beta' }),
    ])
    expect(outcomes.filter((outcome) => outcome === 'registered')).toHaveLength(1)
    expect(outcomes.filter((outcome) => outcome === 'conflict')).toHaveLength(1)
    const winner = outcomes[0] === 'registered' ? 'agent-alpha' : 'agent-beta'
    // The durable resolution is the conflict (never a guessed delivery); the winning owner is
    // readable on the record itself, at revision 1 — the loser never overwrote it.
    const resolution = await h.deps.bindings.resolve('dev', REPO, 7)
    expect(resolution?.kind).toBe('conflict')
    const raw = await h.redis.call('GET', [bindingKey('dev', REPO, 7)])
    const record = JSON.parse(String(raw))
    expect(record.binding.originAgentId).toBe(winner)
    expect(record.binding.revision).toBe(1)
    const blocker = await h.deps.intents.read(unboundBlockerKey('dev', REPO, 7))
    expect(blocker?.kind).toBe('owner_conflict')
  })

  test('concurrent identical registrations are one claim plus a true no-op: the revision never moves', async () => {
    const h = await verdictHarness()
    const outcomes = await Promise.all([registerOwner(h), registerOwner(h)])
    expect(outcomes.filter((outcome) => outcome === 'registered')).toHaveLength(1)
    expect(outcomes.filter((outcome) => outcome === 'duplicate')).toHaveLength(1)
    const resolved = await h.deps.bindings.resolve('dev', REPO, 7)
    expect(resolved?.kind === 'binding' && resolved.record.binding.revision).toBe(1)
    expect(resolved?.kind === 'binding' && resolved.record.history).toHaveLength(0)
  })

  test('a handoff against an unbound PR is refused, and against the wrong owner changes nothing', async () => {
    const h = await verdictHarness()
    const reg = { repo: REPO, pr: 7, originAgentId: 'agent-beta', ticket: '14643', source: 'delegated' as const, actor: 'agent-beta' }
    expect(await h.deps.bindings.transferOwnership('dev', 'agent-alpha', reg)).toBe('unbound')
    await registerOwner(h, { originAgentId: 'agent-alpha' })
    expect(await h.deps.bindings.transferOwnership('dev', 'agent-wrong', reg)).toBe('not_owner')
    const resolved = await h.deps.bindings.resolve('dev', REPO, 7)
    expect(resolved?.kind === 'binding' && resolved.record.binding.originAgentId).toBe('agent-alpha')
    expect(resolved?.kind === 'binding' && resolved.record.binding.revision).toBe(1)
    // The authorized handoff (expected owner is exactly the current one) is the only advance.
    expect(await h.deps.bindings.transferOwnership('dev', 'agent-alpha', reg)).toBe('transferred')
    const moved = await h.deps.bindings.resolve('dev', REPO, 7)
    expect(moved?.kind === 'binding' && moved.record.binding.originAgentId).toBe('agent-beta')
    expect(moved?.kind === 'binding' && moved.record.binding.revision).toBe(2)
    expect(moved?.kind === 'binding' && moved.record.history).toHaveLength(1)
  })
})

describe('validation of the native state on every delivery', () => {
  test('a dismissed or stale review is skipped', async () => {
    for (const over of [{ dismissed: true }, { stale: true }]) {
      const h = await verdictHarness()
      await registerOwner(h)
      h.forgejo.reviewState = { state: 'REQUEST_CHANGES', login: CODE_REVIEWER_LOGIN, commitId: HEAD_SHA, stale: over.stale === true, dismissed: over.dismissed === true }
      const out = await handleVerdictEvent(await h.message(changesRequestedEnvelope()), 1, verdictSettingsFixture(), h.deps)
      expect(out.action).toBe('ack')
      expect(out.action === 'ack' && out.code.startsWith('review_')).toBe(true)
      expect(h.sender.sends).toHaveLength(0)
    }
  })

  test('a moved head is skipped (the review is not at the current full head)', async () => {
    const h = await verdictHarness()
    await registerOwner(h)
    h.forgejo.pullState = { state: 'open', draft: false, merged: false, head: 'b'.repeat(40), base: 'release-01.12.06a' }
    h.forgejo.reviewState = { state: 'REQUEST_CHANGES', login: CODE_REVIEWER_LOGIN, commitId: HEAD_SHA, stale: false, dismissed: false }
    const out = await handleVerdictEvent(await h.message(changesRequestedEnvelope()), 1, verdictSettingsFixture(), h.deps)
    expect(out).toEqual({ action: 'ack', code: 'head_moved' })
    expect(h.sender.sends).toHaveLength(0)
  })

  test('a review whose native state contradicts the event verdict is skipped', async () => {
    const h = await verdictHarness()
    await registerOwner(h)
    // The event says changes_requested but Forgejo still reads APPROVED.
    h.forgejo.reviewState = { state: 'APPROVED', login: CODE_REVIEWER_LOGIN, commitId: HEAD_SHA, stale: false, dismissed: false }
    const out = await handleVerdictEvent(await h.message(changesRequestedEnvelope()), 1, verdictSettingsFixture(), h.deps)
    expect(out).toEqual({ action: 'ack', code: 'review_not_changes_requested' })
    expect(h.sender.sends).toHaveLength(0)
  })

  test('a review by another login is skipped', async () => {
    const h = await verdictHarness()
    await registerOwner(h)
    h.forgejo.reviewState = { state: 'REQUEST_CHANGES', login: 'someone-else', commitId: HEAD_SHA, stale: false, dismissed: false }
    const out = await handleVerdictEvent(await h.message(changesRequestedEnvelope()), 1, verdictSettingsFixture(), h.deps)
    expect(out).toEqual({ action: 'ack', code: 'reviewer_not_configured' })
    expect(h.sender.sends).toHaveLength(0)
  })
})

describe('durable intent uniqueness and crash safety', () => {
  test('a crash after send before receipt resends with the SAME stable message identity', async () => {
    const h = await verdictHarness()
    await registerOwner(h)
    const msg = await h.message(changesRequestedEnvelope())
    // First delivery: claimed and sent, but the process dies before the receipt is recorded.
    const intents = new VerdictIntents({ call: h.redis.call })
    await intents.claim(CHANGES_INTENT, 30) // the claim survived, the receipt did not
    const out = await handleVerdictEvent(msg, 2, verdictSettingsFixture(), h.deps)
    expect(out).toEqual({ action: 'ack', code: 'verdict_sent' })
    expect(h.sender.sends).toHaveLength(1)
    expect(h.sender.sends[0].messageId).toBe(transportMessageId(CHANGES_INTENT))
    // The receiver dedupes on (recipient, envelope id): the retry carries the same identity.
    const stored = await intents.read(intentKey(CHANGES_INTENT))
    expect(stored?.status).toBe('delivered')
    expect(stored?.messageId).toBe(transportMessageId(CHANGES_INTENT))
  })

  test('a delivered intent is never sent twice, even after a restart (fresh stores, same Redis)', async () => {
    const h = await verdictHarness()
    await registerOwner(h)
    const msg = await h.message(changesRequestedEnvelope())
    await handleVerdictEvent(msg, 1, verdictSettingsFixture(), h.deps)
    // A restart: new store instances over the same durable Redis.
    const restarted = {
      ...h.deps,
      bindings: new VerdictBindings({ call: h.redis.call }),
      intents: new VerdictIntents({ call: h.redis.call }),
    }
    expect(await handleVerdictEvent(msg, 1, verdictSettingsFixture(), restarted)).toEqual({ action: 'ack', code: 'verdict_duplicate' })
    expect(h.sender.sends).toHaveLength(1)
  })

  test('distinct reviews at the same head are distinct intents and all survive', async () => {
    const h = await verdictHarness()
    await registerOwner(h)
    await handleVerdictEvent(await h.message(changesRequestedEnvelope()), 1, verdictSettingsFixture(), h.deps)
    h.forgejo.reviewState = { state: 'APPROVED', login: CODE_REVIEWER_LOGIN, commitId: HEAD_SHA, stale: false, dismissed: false }
    await handleVerdictEvent(await h.message(approvalEnvelope()), 1, verdictSettingsFixture(), h.deps)
    expect(h.sender.sends).toHaveLength(2)
    expect(h.sender.sends[0].messageId).not.toBe(h.sender.sends[1].messageId)
  })
})

describe('transport failures and the durable blocker', () => {
  test('a failed send is retried with backoff while deliveries remain', async () => {
    const h = await verdictHarness()
    await registerOwner(h)
    h.sender.fail = 'transport_unavailable'
    const out = await handleVerdictEvent(await h.message(changesRequestedEnvelope()), 1, verdictSettingsFixture(), h.deps)
    expect(out.action).toBe('nak')
    expect(out.action === 'nak' && out.delayMs).toBe(5_000)
    expect(h.sender.sends).toHaveLength(0)
  })

  test('spent deliveries write the single terminal blocker and terminate', async () => {
    const h = await verdictHarness()
    await registerOwner(h)
    h.sender.fail = 'transport_unavailable'
    const out = await handleVerdictEvent(await h.message(changesRequestedEnvelope()), 3, verdictSettingsFixture({ maxDeliver: 3 }), h.deps)
    expect(out).toEqual({ action: 'term', code: 'deliveries_spent' })
    const blocker = await h.deps.intents.read(terminalBlockerKey(CHANGES_INTENT))
    expect(blocker?.kind).toBe('delivery_blocked')
  })
})

describe('trust and scope', () => {
  test('an untrusted signature is acked and never delivered', async () => {
    const h = await verdictHarness()
    await registerOwner(h)
    const unsigned = changesRequestedEnvelope()
    const out = await handleVerdictEvent({ subject: pr7Subject(), data: unsigned }, 1, verdictSettingsFixture(), h.deps)
    expect(out.action).toBe('ack')
    expect(h.sender.sends).toHaveLength(0)
  })

  test('a subject that does not match the body is acked and never delivered', async () => {
    const h = await verdictHarness()
    await registerOwner(h)
    const msg = await h.message(changesRequestedEnvelope())
    const out = await handleVerdictEvent({ subject: 'forgejo.v1.evil.evil.pr.99.review.changes_requested', data: msg.data }, 1, verdictSettingsFixture(), h.deps)
    expect(out).toEqual({ action: 'ack', code: 'subject_mismatch' })
    expect(h.sender.sends).toHaveLength(0)
  })

  test('a non-verdict event type is acked unread', async () => {
    const h = await verdictHarness()
    await registerOwner(h)
    const { prEnvelope } = await import('./_forgejo_event_consumer_fixtures.ts')
    const msg = await h.message(prEnvelope())
    expect(await handleVerdictEvent(msg, 1, verdictSettingsFixture(), h.deps)).toEqual({ action: 'ack', code: 'event_type_ignored' })
    expect(h.sender.sends).toHaveLength(0)
  })

  test('a repo outside the scope is skipped', async () => {
    const h = await verdictHarness()
    await registerOwner(h, { originAgentId: 'agent-alpha' })
    const msg = await h.message(changesRequestedEnvelope({}, { number: 7 }))
    const out = await handleVerdictEvent(msg, 1, verdictSettingsFixture({ scope: { repos: ['other-org/other'], excludeRepos: [], basePatterns: ['release-*'], codeReviewerLogin: CODE_REVIEWER_LOGIN } }), h.deps)
    expect(out).toEqual({ action: 'ack', code: 'repo_not_configured' })
    expect(h.sender.sends).toHaveLength(0)
  })
})

function pr7Subject(): string {
  return `forgejo.v1.example-team.onshot-sandbox.pr.7.review.changes_requested`
}

describe('the review dispatch path is unchanged', () => {
  test('the dispatch filter still omits review.changes_requested', () => {
    expect(TRIGGER_EVENT_TYPES).toEqual(['pr.opened', 'pr.reopened', 'pr.synchronized', 'pr.draft_changed', 'review.approved'])
    expect(VERDICT_EVENT_TYPES).toEqual(['review.approved', 'review.changes_requested'])
    const filters = filterSubjects('forgejo.v1')
    expect(filters).not.toContain('forgejo.v1.*.*.pr.*.review.changes_requested')
    expect(verdictFilterSubjects('forgejo.v1')).toEqual([
      'forgejo.v1.*.*.pr.*.review.approved', 'forgejo.v1.*.*.pr.*.review.changes_requested',
    ])
  })

  test('the review consumer still ignores review.changes_requested', () => {
    const parsed = parsePrEvent(changesRequestedEnvelope())
    expect(parsed).toEqual({ code: 'event_type_ignored' })
    const scope = { repos: [REPO], excludeRepos: [] as string[], basePatterns: ['release-*'], codeReviewerLogin: CODE_REVIEWER_LOGIN }
    expect(triggerSkip({
      id: 'r2', eventType: 'review.changes_requested', repo: REPO, pr: 7, head: HEAD_SHA, headRef: 'feat/14643-x',
      base: 'release-01.12.06a', state: 'open', draft: false, merged: false,
      review: { id: 11, reviewer: CODE_REVIEWER_LOGIN, commitId: HEAD_SHA, dismissed: false, stale: false },
    }, scope)).toBe('event_type_ignored')
  })
})

describe('the directed message', () => {
  test('the body is short and carries repo/PR, head, review id and link, ticket and verdict', () => {
    const body = verdictBody({ verdict: 'REQUEST_CHANGES', repo: REPO, pr: 7, head: HEAD_SHA, reviewId: 11, ticket: '14643', forgejoUrl: 'https://forgejo.test/' })
    expect(body.length).toBeLessThan(500)
    expect(body).toContain('REQUEST_CHANGES')
    expect(body).toContain(`${REPO}#7`)
    expect(body).toContain(HEAD_SHA)
    expect(body).toContain('review 11')
    expect(body).toContain('ticket #14643')
    expect(body).toContain('https://forgejo.test/example-team/oneshot-sandbox/pulls/7')
  })

  test('the binding key is namespaced by environment, canonical repository and PR', () => {
    expect(bindingKey('dev', REPO, 7)).toBe(`a2a:verdict:binding:dev:${REPO}|7`)
    expect(bindingKey('prod', REPO, 7)).not.toBe(bindingKey('dev', REPO, 7))
    expect(intentKey(APPROVED_INTENT)).toContain('|9|')
    expect(intentKey(APPROVED_INTENT)).toContain('r1')
    const redis = new FakeRedis()
    const other = new VerdictBindings({ call: redis.call })
    expect(intentKey({ ...APPROVED_INTENT, verdict: 'REQUEST_CHANGES' })).not.toBe(intentKey(APPROVED_INTENT))
    expect(intentKey({ ...APPROVED_INTENT, revision: 2 })).not.toBe(intentKey(APPROVED_INTENT))
    expect(other).toBeInstanceOf(VerdictBindings)
  })
})
