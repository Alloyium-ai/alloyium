import { describe, expect, test } from 'bun:test'
import { backoffMs, handleEvent } from '../src/forgejo/forgejo_event_consumer_handler.ts'
import { ReviewIntake } from '../src/review/oneshot_review_intake.ts'
import {
  approvalEnvelope, handlerHarness, handlerSettingsFixture, HEAD_SHA, prEnvelope, signedMessage, subjectOf, testKeys,
} from './_forgejo_event_consumer_fixtures.ts'

const SETTINGS = handlerSettingsFixture()
type Harness = Awaited<ReturnType<typeof handlerHarness>>
const roles = (h: Harness): unknown[] => h.redis.intake().map((spec) => spec.role)
const handle = async (h: Harness, bytes: Uint8Array, delivered = 1, settings = SETTINGS) => handleEvent(await h.message(bytes), delivered, settings, h.deps)

describe('handleEvent: PR events', () => {
  test('a PR opened into release-* queues only the code-reviewer job and acks', async () => {
    const h = await handlerHarness()
    expect(await handle(h, prEnvelope())).toEqual({ action: 'ack', code: 'handled' })
    expect(roles(h)).toEqual(['code-reviewer'])
    expect(h.redis.intake()[0].requester).toBe('forgejo-event-consumer-dev')
    expect(h.redis.intake()[0].endpoint).toBe('east,west')
    expect(h.forgejo.calls).toEqual(['pull example-team/oneshot-sandbox#7'])
  })

  test('the job runs on the endpoint pool of the settings revision in force', async () => {
    const h = await handlerHarness()
    await handle(h, prEnvelope(), 1, handlerSettingsFixture({ endpoint: 'north' }))
    expect(h.redis.intake().map((spec) => spec.endpoint)).toEqual(['north'])
  })

  test('a duplicate event queues one job per key', async () => {
    const h = await handlerHarness()
    await handle(h, prEnvelope())
    expect(await handle(h, prEnvelope(), 2)).toEqual({ action: 'ack', code: 'handled' })
    await handle(h, prEnvelope({ event_type: 'pr.reopened', event_id: 'e2' }))
    expect(roles(h)).toEqual(['code-reviewer'])
  })

  test('a new head queues a new code-reviewer job', async () => {
    const h = await handlerHarness()
    await handle(h, prEnvelope())
    h.forgejo.pullState = { ...h.forgejo.pullState!, head: 'b'.repeat(40) }
    await handle(h, prEnvelope({ event_type: 'pr.synchronized' }, { head_sha: 'b'.repeat(40) }))
    expect(h.redis.intake().map((spec) => [spec.role, spec.head])).toEqual([['code-reviewer', HEAD_SHA], ['code-reviewer', 'b'.repeat(40)]])
  })

  test('the queued spec carries the freshly read base when the PR was rebased after the event (review 10039)', async () => {
    // The event payload says release-01.12.06a; Forgejo freshly reads release-02.12.07a.
    // The spec must carry the base freshSkip validated, not the stale event base.
    const h = await handlerHarness()
    h.forgejo.pullState = { ...h.forgejo.pullState!, base: 'release-02.12.07a' }
    expect(await handle(h, prEnvelope())).toEqual({ action: 'ack', code: 'handled' })
    expect(h.redis.intake().map((spec) => [spec.role, spec.base])).toEqual([['code-reviewer', 'release-02.12.07a']])
  })

  test('a non-release base queues no job and reads nothing', async () => {
    const h = await handlerHarness()
    expect(await handle(h, prEnvelope({}, { base_ref: 'main' }))).toEqual({ action: 'ack', code: 'base_not_matched' })
    expect(h.redis.calls).toEqual([])
    expect(h.forgejo.calls).toEqual([])
  })

  test('probe P3: a draft made ready (pr.draft_changed, draft false) queues the code-reviewer job', async () => {
    const h = await handlerHarness()
    expect(await handle(h, prEnvelope({ event_type: 'pr.draft_changed' }))).toEqual({ action: 'ack', code: 'handled' })
    expect(roles(h)).toEqual(['code-reviewer'])
  })

  test('a PR made a draft (pr.draft_changed, draft true) queues nothing', async () => {
    const h = await handlerHarness()
    expect(await handle(h, prEnvelope({ event_type: 'pr.draft_changed' }, { draft: true }))).toEqual({ action: 'ack', code: 'pr_draft' })
    expect(h.redis.calls).toEqual([])
  })

  test('an excluded repository queues nothing', async () => {
    const h = await handlerHarness()
    const settings = handlerSettingsFixture({ scope: { ...SETTINGS.scope, repos: ['*'], excludeRepos: ['example-team/oneshot-sandbox'] } })
    expect(await handle(h, prEnvelope(), 1, settings)).toEqual({ action: 'ack', code: 'repo_excluded' })
    expect(h.redis.calls).toEqual([])
  })
})

describe('handleEvent: Forgejo state at handling time', () => {
  test('a late event with no Redis record skips an existing native verdict for the target role at head', async () => {
    for (const state of ['APPROVED', 'REQUEST_CHANGES', 'COMMENT']) {
      const harness = await handlerHarness()
      harness.forgejo.reviews = [{ ...harness.forgejo.reviewState!, state }]
      expect(await handle(harness, prEnvelope(), 2)).toEqual({ action: 'ack', code: 'already_reviewed' })
      expect(harness.redis.calls).toEqual([])
      await handle(harness, approvalEnvelope())
      expect(roles(harness)).toEqual(['security-auditor'])
    }
  })

  test('an audit replay checks the configured auditor, not the author of the approval', async () => {
    const harness = await handlerHarness()
    const settings = handlerSettingsFixture({ scope: { ...SETTINGS.scope, securityAuditorLogin: 'audit-role' } })
    harness.forgejo.reviews = [{ ...harness.forgejo.reviewState!, login: 'audit-role' }]
    expect(await handle(harness, approvalEnvelope(), 2, settings)).toEqual({ action: 'ack', code: 'already_reviewed' })
    expect(harness.redis.calls).toEqual([])
  })

  test('unrelated, stale, dismissed, pending or incomplete reviews do not suppress a job', async () => {
    const harness = await handlerHarness()
    harness.forgejo.reviews = [
      { login: 'other' }, { commitId: 'f'.repeat(40) }, { stale: true }, { dismissed: true },
      { stale: null }, { dismissed: null }, { state: 'PENDING' }, { state: null },
    ].map((change) => ({ ...harness.forgejo.reviewState!, ...change }))
    await handle(harness, prEnvelope())
    expect(roles(harness)).toEqual(['code-reviewer'])
  })

  test('a failed native review listing retries without writing to Redis', async () => {
    const harness = await handlerHarness()
    harness.forgejo.listReviews = async () => { throw new Error('unavailable') }
    expect((await handle(harness, prEnvelope())).action).toBe('nak')
    expect((await handle(harness, prEnvelope(), SETTINGS.maxDeliver)).action).toBe('term')
    expect(harness.redis.calls).toEqual([])
  })

  test('probe P2: an approval at H1 after the PR moved to H2 queues no audit', async () => {
    const h = await handlerHarness()
    const H2 = 'c'.repeat(40)
    h.forgejo.pullState = { ...h.forgejo.pullState!, head: H2 }
    h.forgejo.reviewState = { ...h.forgejo.reviewState!, stale: true }
    await handle(h, prEnvelope({ event_type: 'pr.synchronized', event_id: 's2' }, { head_sha: H2 }))
    expect(await handle(h, approvalEnvelope())).toEqual({ action: 'ack', code: 'head_moved' })
    expect(h.redis.intake().map((spec) => [spec.role, spec.head])).toEqual([['code-reviewer', H2]])
  })

  test('a delayed pr.opened after the head moved queues no stale code review', async () => {
    const h = await handlerHarness()
    h.forgejo.pullState = { ...h.forgejo.pullState!, head: 'c'.repeat(40) }
    expect(await handle(h, prEnvelope())).toEqual({ action: 'ack', code: 'head_moved' })
    expect(h.redis.calls).toEqual([])
  })

  test('a review that Forgejo reports stale, dismissed, not approved, by another login or at another commit queues no audit', async () => {
    const cases: Array<[Record<string, unknown>, string]> = [
      [{ stale: true }, 'review_stale'],
      [{ dismissed: true }, 'review_dismissed'],
      [{ state: 'REQUEST_CHANGES' }, 'review_not_approved'],
      [{ login: 'someone-else' }, 'reviewer_not_code_reviewer'],
      [{ commitId: 'd'.repeat(40) }, 'review_not_at_head'],
    ]
    for (const [over, code] of cases) {
      const h = await handlerHarness()
      h.forgejo.reviewState = { ...h.forgejo.reviewState!, ...over }
      expect(await handle(h, approvalEnvelope()), code).toEqual({ action: 'ack', code })
      expect(h.redis.calls, code).toEqual([])
    }
  })

  test('a PR or review that Forgejo does not find queues nothing', async () => {
    const h = await handlerHarness()
    h.forgejo.reviewState = null
    expect(await handle(h, approvalEnvelope())).toEqual({ action: 'ack', code: 'review_not_found' })
    h.forgejo.pullState = null
    expect(await handle(h, prEnvelope())).toEqual({ action: 'ack', code: 'pr_not_found' })
    expect(h.redis.calls).toEqual([])
  })

  test('a Forgejo read error is not acked: nak with backoff, then term when deliveries are spent', async () => {
    const h = await handlerHarness()
    h.forgejo.fail = 'timeout'
    expect(await handle(h, approvalEnvelope())).toEqual({ action: 'nak', code: 'event_handling_failed', delayMs: 5_000 })
    expect(await handle(h, approvalEnvelope(), 3)).toEqual({ action: 'term', code: 'deliveries_spent' })
    expect(h.redis.calls).toEqual([])
  })
})

describe('handleEvent: input trust', () => {
  test('probe P1: an approval with a bogus signature queues nothing and is counted', async () => {
    const h = await handlerHarness()
    const message = await h.message(approvalEnvelope())
    const forged = JSON.parse(new TextDecoder().decode(message.data))
    forged.sig = { alg: 'ed25519', kid: 'attacker:000000000000', value: 'AAAA' }
    const out = await handleEvent({ subject: message.subject, data: new TextEncoder().encode(JSON.stringify(forged)) }, 1, SETTINGS, h.deps)
    expect(out).toEqual({ action: 'ack', code: 'signature_kid_unknown' })
    expect(h.redis.calls).toEqual([])
    expect(h.forgejo.calls).toEqual([])
    expect(h.lines.filter((line) => line.event === 'event_untrusted').map((line) => line.fields?.count)).toEqual([1])
  })

  test('an unsigned event, a bad signature value and a key of another publisher queue nothing', async () => {
    const h = await handlerHarness()
    const plain = JSON.parse(new TextDecoder().decode(prEnvelope()))
    const unsigned = { subject: subjectOf(plain), data: prEnvelope() }
    expect(await handleEvent(unsigned, 1, SETTINGS, h.deps)).toEqual({ action: 'ack', code: 'signature_missing' })
    const message = await h.message(prEnvelope())
    const tampered = JSON.parse(new TextDecoder().decode(message.data))
    tampered.pr.head_sha = 'f'.repeat(40)
    expect(await handleEvent({ subject: message.subject, data: new TextEncoder().encode(JSON.stringify(tampered)) }, 1, SETTINGS, h.deps)).toEqual({ action: 'ack', code: 'signature_invalid' })
    const other = await signedMessage(prEnvelope(), await testKeys('another-publisher'))
    expect(await handleEvent(other, 1, SETTINGS, h.deps)).toEqual({ action: 'ack', code: 'signature_kid_unknown' })
    const noKid = JSON.parse(new TextDecoder().decode(message.data))
    delete noKid.sig.kid
    expect(await handleEvent({ subject: message.subject, data: new TextEncoder().encode(JSON.stringify(noKid)) }, 1, SETTINGS, h.deps)).toEqual({ action: 'ack', code: 'signature_invalid' })
    expect(h.redis.calls).toEqual([])
  })

  test('a signed body on another subject queues nothing (subject bound to repository, PR and type)', async () => {
    const h = await handlerHarness()
    const message = await h.message(prEnvelope())
    for (const subject of [
      'forgejo.v1.example-team.oneshot-sandbox.pr.7.review.approved',
      'forgejo.v1.example-team.oneshot-sandbox.pr.8.opened',
      'forgejo.v1.example-team.other-repo.pr.7.opened',
    ]) {
      expect(await handleEvent({ subject, data: message.data }, 1, SETTINGS, h.deps), subject).toEqual({ action: 'ack', code: 'subject_mismatch' })
    }
    expect(h.redis.calls).toEqual([])
  })
})

describe('handleEvent: approvals', () => {
  test('the code reviewer approval at the head queues one security-auditor job at that head', async () => {
    const h = await handlerHarness()
    expect(await handle(h, approvalEnvelope())).toEqual({ action: 'ack', code: 'handled' })
    expect(h.redis.intake().map((spec) => [spec.role, spec.head])).toEqual([['security-auditor', HEAD_SHA]])
    expect(h.forgejo.calls).toEqual(['pull example-team/oneshot-sandbox#7', 'review example-team/oneshot-sandbox#7/9'])
  })

  test('the review read from Forgejo is the review of the event (its id)', async () => {
    const h = await handlerHarness()
    expect(await handle(h, approvalEnvelope({ id: 12 }))).toEqual({ action: 'ack', code: 'handled' })
    expect(h.forgejo.calls).toEqual(['pull example-team/oneshot-sandbox#7', 'review example-team/oneshot-sandbox#7/12'])
  })

  test('the code reviewer approval at an old head queues no job', async () => {
    const h = await handlerHarness()
    expect(await handle(h, approvalEnvelope({ commit_id: 'b'.repeat(40) }))).toEqual({ action: 'ack', code: 'review_not_at_head' })
    expect(h.redis.calls).toEqual([])
  })

  test('the security auditor approval queues no job', async () => {
    const h = await handlerHarness()
    expect(await handle(h, approvalEnvelope({ reviewer: 'agent-security-auditor' }))).toEqual({ action: 'ack', code: 'reviewer_not_code_reviewer' })
    expect(h.redis.calls).toEqual([])
  })

  test('a duplicate approval event queues one security-auditor job', async () => {
    const h = await handlerHarness()
    await handle(h, approvalEnvelope())
    await handle(h, approvalEnvelope(), 2)
    await handle(h, approvalEnvelope({ id: 10 }))
    expect(roles(h)).toEqual(['security-auditor'])
  })

  test('open, then approval at the head: the code review first, then the audit', async () => {
    const h = await handlerHarness()
    await handle(h, prEnvelope())
    expect(roles(h)).toEqual(['code-reviewer'])
    await handle(h, approvalEnvelope())
    expect(roles(h)).toEqual(['code-reviewer', 'security-auditor'])
  })

  test('other review verdicts queue no job', async () => {
    const h = await handlerHarness()
    for (const eventType of ['review.changes_requested', 'review.commented', 'review.dismissed']) {
      expect(await handle(h, prEnvelope({ event_type: eventType }))).toEqual({ action: 'ack', code: 'event_type_ignored' })
    }
    expect(h.redis.calls).toEqual([])
  })
})

describe('handleEvent: delivery', () => {
  test('a failed intake write is not acked: nak with backoff', async () => {
    const h = await handlerHarness()
    h.redis.failXadd = true
    expect(await handle(h, prEnvelope())).toEqual({ action: 'nak', code: 'event_handling_failed', delayMs: 5_000 })
    expect(await handle(h, approvalEnvelope(), 2)).toEqual({ action: 'nak', code: 'event_handling_failed', delayMs: 10_000 })
    expect(h.lines.some((line) => line.event === 'event_handling_failed' && line.level === 'warn')).toBe(true)
    expect(h.redis.intake()).toEqual([])
  })

  test('the redelivery after a failed write queues the job once', async () => {
    const h = await handlerHarness()
    h.redis.failXadd = true
    expect((await handle(h, prEnvelope())).action).toBe('nak')
    h.redis.failXadd = false
    expect((await handle(h, prEnvelope(), 2)).action).toBe('ack')
    expect(roles(h)).toEqual(['code-reviewer'])
  })

  test('spent deliveries terminate the message with an error line', async () => {
    const h = await handlerHarness()
    h.redis.failXadd = true
    expect(await handle(h, prEnvelope(), 3)).toEqual({ action: 'term', code: 'deliveries_spent' })
    expect(h.lines.some((line) => line.event === 'event_handling_abandoned' && line.level === 'error')).toBe(true)
  })

  test('an unusable payload is terminated; an event type it does not read is acked', async () => {
    const h = await handlerHarness()
    expect(await handleEvent({ subject: 'forgejo.v1.x.y.pr.1.opened', data: new TextEncoder().encode('nope') }, 1, SETTINGS, h.deps)).toEqual({ action: 'term', code: 'event_not_json' })
    expect(await handle(h, prEnvelope({ event_type: 'pr.closed' }))).toEqual({ action: 'ack', code: 'event_type_ignored' })
    expect(h.redis.calls).toEqual([])
  })

  test('dev and prod consumers that both read one event queue one job (one record key)', async () => {
    const h = await handlerHarness()
    const prod = { ...h.deps, intake: new ReviewIntake({ call: h.redis.call, prefix: 'oneshot:' }) }
    await handle(h, prEnvelope())
    expect(await handleEvent(await h.message(prEnvelope()), 1, handlerSettingsFixture({ requester: 'forgejo-event-consumer' }), prod)).toEqual({ action: 'ack', code: 'handled' })
    expect(h.redis.intake().map((spec) => spec.requester)).toEqual(['forgejo-event-consumer-dev'])
  })
})

describe('backoffMs', () => {
  test('doubles from base seconds and stops at max seconds', () => {
    const retry = { baseSeconds: 5, maxSeconds: 300 }
    expect([1, 2, 3, 6, 7, 50].map((delivered) => backoffMs(retry, delivered))).toEqual([5_000, 10_000, 20_000, 160_000, 300_000, 300_000])
  })
})
