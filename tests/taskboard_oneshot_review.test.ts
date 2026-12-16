import {workflow} from './current_ci_fixture.ts'
// taskboard review requests through the one-shot queue with full review authority.
// Routing per signed config, the queue intake, the verdict write-back, redelivery idempotency,
// re-freeze after a moved head, and alerts for anything unknown.
import { describe, expect, test } from 'bun:test'
import { CODEX_FLEET_DEFAULTS_SURFACE } from '../src/codex/codex_fleet_defaults.ts'
import { emptyRuntimeConfigSnapshot, RuntimeConfigResolver } from '../src/runtime/runtime_config_plane.ts'
import { TaskboardHttpRunStore, createOneshotReviewWiring, processTaskboardEvent } from '../src/taskboard/taskboard_event_dispatcher.ts'
import { ONESHOT_RESULTS_STREAM, OneshotResultsConsumer, type OneshotResultEvent } from '../src/taskboard/taskboard_oneshot_queue.ts'
import {
  ONESHOT_REVIEW_KEY_PREFIX,
  REVIEW_AUTHORITY_KEY,
  REVIEW_ENDPOINT_KEY,
  REVIEW_ROUTE_KEY,
  buildOneshotReviewSpec,
  dispatchOneshotReview,
  handleOneshotReviewResult,
  isOneshotReviewKey,
  parseReviewIntakeKey,
  readPullRequestState,
  resolveReviewRoute,
  reviewEventHash,
  reviewIntakeKey,
  type PullRequestState,
  type ReviewKey,
  type ReviewLedger,
} from '../src/taskboard/taskboard_oneshot_review.ts'
import { FakeStreamRedis } from './_fake_oneshot_redis.ts'

const AGENT = 'taskboard-dispatcher'
const HEAD = 'a'.repeat(40), MOVED = 'b'.repeat(40)
const ONESHOT = { route: 'oneshot' as const, authority: 'full' as const, endpoint: 'east,west', revision: 78 }
const provenance = { actor_id: 'fixture', reason: 'review routing', recorded_at: '2026-11-01T00:00:00.000Z' }

type Row = { key: string; value: unknown; target: string; subject?: string }
function resolver(rows: Row[], telemetry: { stale?: boolean; fallback?: boolean } = {}) {
  const s = emptyRuntimeConfigSnapshot('dev', provenance, { project_registry_mode: 'legacy',
    freshness: { authorization_stale_after_ms: 600000, configuration_stale_after_ms: 600000 } })
  s.migration.surfaces[CODEX_FLEET_DEFAULTS_SURFACE] = 'store'
  s.revision = 78
  rows.forEach((row, i) => s.config.push({ entry_id: `row-${i}`, key: row.key, value: row.value,
    subject_pattern: row.subject ?? AGENT, target_pattern: row.target, provenance } as any))
  return new RuntimeConfigResolver({ async read() {
    return { ok: true, snapshot: s, telemetry: { db_revision: 78, projection_revision: 78, effective_revision: 78,
      stale: telemetry.stale ?? false, fallback: telemetry.fallback ?? false, source: 'redis', propagation_latency_ms: 0,
      projection_sha256: null, stale_age_ms: 0 } } as any } })
}
const fleet = (route: unknown, authority: unknown = 'full', endpoint: unknown = 'east,west'): Row[] => [
  { key: REVIEW_ROUTE_KEY, value: route, target: `agent:${AGENT}` },
  { key: REVIEW_AUTHORITY_KEY, value: authority, target: `agent:${AGENT}` },
  { key: REVIEW_ENDPOINT_KEY, value: endpoint, target: `agent:${AGENT}` },
]
const decide = (rows: Row[], role = 'code-reviewer', projectId: number | null = 13, telemetry = {}) =>
  resolveReviewRoute({ resolver: resolver(rows, telemetry), agentId: AGENT, projectId, role })

describe('review route per signed config (13283)', () => {
  test('the dispatcher row routes every project and role', async () => {
    expect(await decide(fleet('oneshot'))).toEqual(ONESHOT)
    expect(await decide(fleet('codex'))).toEqual({ route: 'codex', revision: 78 })
  })

  test('a project row overrides the dispatcher row, and a project+role row overrides both', async () => {
    const rows = [...fleet('oneshot'), { key: REVIEW_ROUTE_KEY, value: 'codex', target: 'project:13' },
      { key: REVIEW_ROUTE_KEY, value: 'oneshot', target: 'project:13:role:security-auditor' },
      { key: REVIEW_AUTHORITY_KEY, value: 'advisory', target: 'project:13:role:security-auditor' }]
    expect(await decide(rows, 'code-reviewer')).toEqual({ route: 'codex', revision: 78 })
    expect(await decide(rows, 'security-auditor')).toEqual({ ...ONESHOT, authority: 'advisory' })
    expect(await decide(rows, 'code-reviewer', 7)).toEqual(ONESHOT)
  })

  test('the authority is a config value: full or advisory', async () => {
    expect((await decide(fleet('oneshot', 'advisory'))).route).toBe('oneshot')
    expect(await decide(fleet('oneshot', 'advisory'))).toMatchObject({ authority: 'advisory' })
  })

  test('missing, invalid, wildcard or foreign rows are unknown, never a default', async () => {
    expect(await decide([])).toEqual({ route: 'unknown', reason: 'review_route_missing' })
    expect(await decide(fleet('opus'))).toEqual({ route: 'unknown', reason: 'review_route_invalid' })
    expect(await decide(fleet('oneshot', 'partial'))).toEqual({ route: 'unknown', reason: 'review_authority_invalid' })
    expect(await decide(fleet('oneshot', 'full', 'nosuch'))).toEqual({ route: 'unknown', reason: 'review_endpoint_invalid' })
    expect(await decide(fleet('oneshot').slice(0, 1))).toEqual({ route: 'unknown', reason: 'review_authority_missing' })
    expect(await decide(fleet('oneshot').slice(0, 2))).toEqual({ route: 'unknown', reason: 'review_endpoint_missing' })
    expect(await decide([{ key: REVIEW_ROUTE_KEY, value: 'oneshot', target: '*' }])).toEqual({ route: 'unknown', reason: 'review_route_missing' })
    expect(await decide(fleet('oneshot').map(row => ({ ...row, subject: 'someone-else' })))).toEqual({ route: 'unknown', reason: 'review_route_missing' })
    expect(await decide(fleet('oneshot'), 'code-reviewer', null)).toEqual({ route: 'unknown', reason: 'review_project_unknown' })
    expect(await decide(fleet('oneshot'), '')).toEqual({ route: 'unknown', reason: 'review_role_unknown' })
  })

  test('a stale or fallback projection is unavailable (retry), not unknown', async () => {
    await expect(decide(fleet('oneshot'), 'code-reviewer', 13, { stale: true })).rejects.toThrow('review_route_config_unavailable')
    await expect(decide(fleet('oneshot'), 'code-reviewer', 13, { fallback: true })).rejects.toThrow('review_route_config_unavailable')
    await expect(resolveReviewRoute({ resolver: null, agentId: AGENT, projectId: 13, role: 'code-reviewer' })).rejects.toThrow('review_route_config_unavailable')
  })
})

const KEY: ReviewKey = { taskId: 13283, requestId: 901, role: 'code-reviewer', eventHash: reviewEventHash('evt-1'), head: HEAD }

describe('review intake spec (13283)', () => {
  test('a review job with the frozen head; the queue owns max_tokens and the timebox', () => {
    const spec = buildOneshotReviewSpec({ key: KEY, repo: 'sample-owner/alloyium', pr: 716, base: 'release-01.10.06a', endpoint: 'east,west', priority: 50 })
    expect(spec).toEqual({ kind: 'review', role: 'code-reviewer', repo: 'sample-owner/alloyium', pr: '716', head: HEAD,
      base: 'release-01.10.06a', endpoint: 'east,west', priority: 50, task: '13283', requester: 'taskboard-dispatcher',
      idempotency_key: reviewIntakeKey(KEY) })
    for (const field of ['max_tokens', 'timeout', 'prompt', 'pr_base']) expect(Object.keys(spec)).not.toContain(field)
    expect(Buffer.byteLength(spec.idempotency_key)).toBeLessThan(256)
  })

  test('the key round-trips and only a review key parses', () => {
    expect(parseReviewIntakeKey(reviewIntakeKey(KEY))).toEqual(KEY)
    expect(isOneshotReviewKey(reviewIntakeKey(KEY))).toBe(true)
    expect(isOneshotReviewKey('taskboard:13283')).toBe(false)
    for (const bad of ['taskboard:13283', `${ONESHOT_REVIEW_KEY_PREFIX}1:2:qa:${'c'.repeat(32)}:${HEAD}`,
      `${ONESHOT_REVIEW_KEY_PREFIX}1:2:code-reviewer:${'c'.repeat(32)}:${HEAD.slice(1)}`, undefined]) expect(parseReviewIntakeKey(bad)).toBeNull()
  })

  for (const [name, change] of [
    ['repo without owner', { repo: 'alloyium' }], ['repo with a path', { repo: 'a/b/c' }], ['pr zero', { pr: 0 }],
    ['bad base', { base: '../main' }], ['unknown endpoint', { endpoint: 'nosuch' }], ['negative priority', { priority: -1 }],
  ] as const) {
    test(`refuses ${name}`, () => {
      expect(() => buildOneshotReviewSpec({ key: KEY, repo: 'a/b', pr: 1, base: 'release-01.10.06a', endpoint: 'east', priority: 50, ...change } as any))
        .toThrow('oneshot_review_spec_invalid')
    })
  }
  test('refuses a head that is not a full commit and a role the queue cannot run', () => {
    const base = { repo: 'a/b', pr: 1, base: 'main', endpoint: 'east', priority: 50 }
    expect(() => buildOneshotReviewSpec({ ...base, key: { ...KEY, head: 'abc' } })).toThrow('oneshot_review_spec_invalid')
    expect(() => buildOneshotReviewSpec({ ...base, key: { ...KEY, role: 'qa' as any } })).toThrow('oneshot_review_spec_invalid')
  })
})

/** An in-memory review ledger with the Redis ledger's rules: one active intake per key, one receipt per event. */
function fakeLedger() {
  const active = new Map<string, { id: string; spec: any; promptTruncated: boolean; promptNote: string }>()
  const events = new Map<string, any>()
  const pushed: any[] = []
  const ledger: ReviewLedger = {
    async submitAtomic(key, eventId, _stream, spec) {
      const receipt = events.get(`${key}\0${eventId}`) ?? active.get(key)
      if (receipt) { events.set(`${key}\0${eventId}`, receipt); return { ...receipt, duplicate: true } }
      const created = { id: `${pushed.length + 1}-0`, spec: JSON.parse(JSON.stringify(spec)), promptTruncated: false, promptNote: '' }
      pushed.push(created.spec)
      active.set(key, created); events.set(`${key}\0${eventId}`, created)
      return { ...created, duplicate: false }
    },
    async readRetained(key, id) { return [...events.values()].find(r => r.id === id && r.spec.idempotency_key === key) ?? null },
    async readActive(key) { return active.get(key) ?? null },
    async clear(key, expected) { if (active.get(key)?.id !== expected) return false; active.delete(key); return true },
  }
  return { ledger, pushed, active }
}
const prState = (head: string, open = true): PullRequestState => ({ ok: true, head, base: 'release-01.10.06a', open, draft: false })
const INPUT = { taskId: 13283, requestId: 901, role: 'code-reviewer', eventId: 'evt-1', repo: 'sample-owner/alloyium', pr: 716, commitSha: HEAD, decision: ONESHOT }

describe('review dispatch (13283)', () => {
  test('a current head is frozen as requested and queued once per event', async () => {
    const { ledger, pushed } = fakeLedger()
    const deps = { ledger, readPullRequest: async () => prState(HEAD), priority: 50 }
    const first = await dispatchOneshotReview(INPUT, deps)
    expect(first).toMatchObject({ ok: true, duplicate: false, head: HEAD })
    expect(first.ok && first.refrozenFrom).toBeFalsy()
    expect(pushed).toEqual([expect.objectContaining({ kind: 'review', role: 'code-reviewer', head: HEAD, pr: '716', endpoint: 'east,west' })])
    expect(await dispatchOneshotReview(INPUT, deps)).toMatchObject({ ok: true, duplicate: true })
    expect(pushed).toHaveLength(1)
  })

  test('the collected brief travels inline and a context failure enqueues nothing', async () => {
    const {ledger,pushed}=fakeLedger()
    const deps={ledger,readPullRequest:async()=>prState(HEAD),priority:50,brief:async()=> 'Acceptance and executed CI evidence'}
    expect(await dispatchOneshotReview(INPUT,deps)).toMatchObject({ok:true})
    expect(pushed[0].prompt).toBe('Acceptance and executed CI evidence')
    const other={...INPUT,eventId:'missing-evidence'}
    expect(await dispatchOneshotReview(other,{...deps,brief:async()=>{throw Error('context unavailable')}}))
      .toMatchObject({ok:false,error:'review_brief_unavailable',retryable:true})
    expect(pushed).toHaveLength(1)
  })

  for (const reason of ['review_brief_context_unavailable','review_brief_binding_invalid','review_brief_head_moved','review_reader_unavailable','review_reader_config_invalid']) {
    test(`persistent dispatch failure reports the exact code: ${reason}`, async () => {
      const {ledger,pushed} = fakeLedger()
      expect(await dispatchOneshotReview(INPUT,{ledger,readPullRequest:async()=>prState(HEAD),priority:50,
        brief:async()=>{throw Error(reason)}})).toEqual({ok:false,error:reason,retryable:false})
      expect(pushed).toHaveLength(0)
    })
  }

  test('a moved head needs a new immutable request', async () => {
    const {ledger,pushed} = fakeLedger()
    expect(await dispatchOneshotReview(INPUT,{ledger,readPullRequest:async()=>prState(MOVED),priority:50})).toMatchObject({ok:false,error:'review_request_head_moved'})
    expect(pushed).toHaveLength(0)
  })

  for (const [name, input, pr, error, retryable] of [
    ['advisory authority', { ...INPUT, decision: { ...ONESHOT, authority: 'advisory' } }, prState(HEAD), 'review_advisory_unsupported_by_queue', false],
    ['qa role', { ...INPUT, role: 'qa' }, prState(HEAD), 'review_role_unsupported_by_queue', false],
    ['commitless request', { ...INPUT, commitSha: null }, prState(HEAD), 'review_binding_incomplete', false],
    ['request without a PR', { ...INPUT, pr: null }, prState(HEAD), 'review_binding_incomplete', false],
    ['closed PR', INPUT, prState(HEAD, false), 'review_pull_request_closed', false],
    ['unreachable Forgejo', INPUT, { ok: false, error: 'review_pull_request_unavailable' }, 'review_pull_request_unavailable', true],
  ] as const) {
    test(`${name}: no intake, ${retryable ? 'retry' : 'alert'}`, async () => {
      const { ledger, pushed } = fakeLedger()
      expect(await dispatchOneshotReview(input as any, { ledger, readPullRequest: async () => pr as PullRequestState, priority: 50 }))
        .toEqual({ ok: false, error, retryable })
      expect(pushed).toEqual([])
    })
  }
})

function resultEvent(overrides: Partial<OneshotResultEvent> = {}): OneshotResultEvent {
  return { entryId: '1700000000000-0', id: 'job-1', status: 'done', verdict: 'APPROVE', head: HEAD,
    idempotency_key: reviewIntakeKey(KEY), requester: 'taskboard-dispatcher', intake_entry_id: '1-0', ...overrides }
}
async function resultHarness(opts: { writeback?: string[]; pr?: PullRequestState } = {}) {
  const { ledger, pushed, active } = fakeLedger()
  await ledger.submitAtomic(reviewIntakeKey(KEY), 'evt-1', 'oneshot:intake',
    buildOneshotReviewSpec({ key: KEY, repo: 'sample-owner/alloyium', pr: 716, base: 'release-01.10.06a', endpoint: 'east,west', priority: 50 }))
  const reviews: any[] = [], comments = new Map<string, string>(), logs: string[] = []
  const actions = [...(opts.writeback ?? [])]
  const deps = {
    verifyReview: async () => true,
    ledger, commentAgent: 'taskboard-dispatcher', log: (m: string) => logs.push(m),
    readPullRequest: async () => opts.pr ?? prState(HEAD),
    submitReview: async (requestId: number, role: string, submission: any) => {
      reviews.push({ requestId, role, ...submission })
      return { action: actions.shift() ?? (reviews.length > 1 ? 'idempotent' : 'submitted'), reason: 'fixture' }
    },
    postComment: async (_task: number, _agent: string, content: string, deliveryId: string) => { comments.set(deliveryId, content) },
  }
  return { deps, reviews, comments, logs, pushed, active }
}

describe('review results write-back (13283)', () => {
  for (const patch of [{intake_entry_id:undefined},{intake_entry_id:'999-0'},{head:undefined}]) {
    test(`unbound result refuses writes: ${JSON.stringify(patch)}`, async () => {
      const h = await resultHarness()
      await handleOneshotReviewResult(resultEvent(patch),h.deps)
      expect(h.reviews).toHaveLength(0)
    })
  }
  for (const fault of ['missing','unreadable','wrong-role','wrong-repo','native-missing','canonical-mismatch']) {
    test(`receipt gate: ${fault}`, async () => {
      const h = await resultHarness()
      if (fault === 'missing') {h.deps.ledger.readActive = async()=>null; h.deps.ledger.readRetained = async()=>null}
      if (fault === 'unreadable') h.deps.ledger.readActive = async()=>{throw Error('offline')}
      if (fault === 'wrong-role') (h.active.values().next().value!.spec as any).role = 'security-auditor'
      if (fault === 'wrong-repo') (h.active.values().next().value!.spec as any).repo = 'invalid'
      if (fault === 'native-missing' || fault === 'canonical-mismatch') h.deps.verifyReview = async()=>false
      for (const status of ['done','failed','cancelled']) await handleOneshotReviewResult(resultEvent({status}),h.deps)
      expect(h.reviews).toHaveLength(0)
      expect(h.comments.size).toBe(0)
      expect(h.active.size).toBe(1)
    })
  }
  for (const reason of ['review_findings_limit_invalid','review_reader_config_invalid','review_reader_unavailable',
    'review_request_token_unavailable','review_brief_context_unavailable','review_native_context_unavailable','review_reader_response_too_large','release_policy_invalid','release_reviewers_invalid','release_repo_invalid','release_limits_invalid','ci_workflow_invalid']) {
    for (const phase of ['request','native']) test(`persistent ${phase} failure alerts once: ${reason}`, async () => {
      const h = await resultHarness()
      h.deps.verifyReview = async (_key?: unknown, _spec?: unknown, verdict?: string | null) => {
        if (phase === 'request' || verdict !== null) throw Error(reason)
        return true
      }
      for (let delivery = 0; delivery < 2; delivery++) {
        expect(await handleOneshotReviewResult(resultEvent(),h.deps)).toEqual({ack:true,outcome:'alerted',detail:reason})
      }
      expect(h.reviews).toHaveLength(0)
      expect(h.comments.size).toBe(1)
      expect([...h.comments.values()][0]).toContain(reason)
      expect(h.logs[0]).toContain(`reason=${reason}`)
      expect(h.active.size).toBe(0)
    })
  }
  for (const reason of ['review_reader_http_failed','release_policy_unavailable','offline']) {
    test(`transient native failure retries: ${reason}`, async () => {
      const h = await resultHarness()
      h.deps.verifyReview = async (_key?: unknown, _spec?: unknown, verdict?: string | null) => {
        if (verdict !== null) throw Error(reason)
        return true
      }
      expect(await handleOneshotReviewResult(resultEvent(),h.deps)).toEqual({ack:false,outcome:'retry',detail:'review_native_binding_unavailable'})
      expect(h.comments.size).toBe(0)
      expect(h.active.size).toBe(1)
      expect(h.reviews).toHaveLength(0)
    })
  }
  test('an alert comment failure retains the receipt for retry', async () => {
    const h = await resultHarness()
    h.deps.verifyReview = async()=>{throw Error('review_reader_config_invalid')}
    h.deps.postComment = async()=>{throw Error('comment service unavailable')}
    await expect(handleOneshotReviewResult(resultEvent(),h.deps)).rejects.toThrow('comment service unavailable')
    expect(h.active.size).toBe(1)
    expect(h.reviews).toHaveLength(0)
  })
  test('a verdict is recorded on the review request with the role credential and the reviewed head', async () => {
    const h = await resultHarness()
    expect(await handleOneshotReviewResult(resultEvent(), h.deps)).toEqual({ ack: true, outcome: 'verdict_recorded', detail: 'APPROVE' })
    expect(h.reviews).toEqual([expect.objectContaining({ requestId: 901, role: 'code-reviewer', verdict: 'APPROVE', commit_sha: HEAD })])
    expect([...h.comments.values()]).toEqual([expect.stringContaining('Review code-reviewer: APPROVE')])
    expect(h.active.size).toBe(0)
  })

  test('a result without a head cannot record a verdict', async () => {
    const h = await resultHarness()
    await handleOneshotReviewResult(resultEvent({ head: undefined }), h.deps)
    expect(h.reviews).toHaveLength(0)
  })

  test('a redelivered result is idempotent: one review, one comment', async () => {
    const h = await resultHarness()
    await handleOneshotReviewResult(resultEvent(), h.deps)
    expect(await handleOneshotReviewResult(resultEvent(), h.deps)).toMatchObject({ ack: true, outcome: 'verdict_recorded' })
    expect(h.comments.size).toBe(1)
    expect(h.reviews).toHaveLength(2)
  })

  test('REQUEST_CHANGES and COMMENT verdicts are recorded too', async () => {
    for (const verdict of ['REQUEST_CHANGES', 'COMMENT']) {
      const h = await resultHarness()
      expect((await handleOneshotReviewResult(resultEvent({ verdict }), h.deps)).detail).toBe(verdict)
      expect(h.reviews[0].verdict).toBe(verdict)
    }
  })

  test('a transport failure keeps the result for retry without a comment', async () => {
    const h = await resultHarness({ writeback: ['failed'] })
    expect(await handleOneshotReviewResult(resultEvent(), h.deps)).toEqual({ ack: false, outcome: 'retry', detail: 'review_writeback_fixture' })
    expect(h.comments.size).toBe(0)
    expect(h.active.size).toBe(1)
  })

  for (const action of ['conflict', 'blocked', 'skipped']) {
    test(`a ${action} write-back alerts and is acknowledged`, async () => {
      const h = await resultHarness({ writeback: [action] })
      expect(await handleOneshotReviewResult(resultEvent(), h.deps)).toMatchObject({ ack: true, outcome: 'alerted', detail: `review_writeback_${action}` })
      expect([...h.comments.values()][0]).toContain('needs attention')
    })
  }

  test('an unknown verdict, status or head alerts without a verdict', async () => {
    for (const [event, reason] of [
      [resultEvent({ verdict: 'LGTM' }), 'review_verdict_unknown'],
      [resultEvent({ status: 'exploded' }), 'review_status_unknown'],
      [resultEvent({ head: MOVED }), 'review_head_mismatch'],
      [resultEvent({ idempotency_key: 'taskboard-review:nonsense' }), 'review_key_invalid'],
    ] as const) {
      const h = await resultHarness()
      expect(await handleOneshotReviewResult(event, h.deps)).toMatchObject({ ack: reason !== 'review_head_mismatch', outcome: reason === 'review_head_mismatch' ? 'retry' : 'alerted', detail: reason })
      expect(h.reviews).toEqual([])
    }
  })

  test('a terminal result without a verdict is reported once and releases the key', async () => {
    for (const status of ['failed', 'timed_out', 'cancelled', 'refused']) {
      const h = await resultHarness()
      expect(await handleOneshotReviewResult(resultEvent({ status, reason: 'no_result' }), h.deps)).toEqual({ ack: true, outcome: 'reported', detail: status })
      expect(h.reviews).toEqual([])
      expect([...h.comments.values()][0]).toContain(`ended ${status}`)
      expect(h.active.size).toBe(0)
    }
    const h = await resultHarness()
    expect(await handleOneshotReviewResult(resultEvent({ status: 'retried' }), h.deps)).toMatchObject({ ack: true, detail: 'retried' })
    expect(h.active.size).toBe(1)
  })

  test('a moved head alerts without rebinding the request', async () => {
    const h = await resultHarness({pr:prState(MOVED)})
    expect(await handleOneshotReviewResult(resultEvent({status:'refused',reason:'head_moved'}),h.deps)).toMatchObject({ack:true,outcome:'alerted',detail:'review_request_head_moved'})
    expect(h.pushed).toHaveLength(1)
  })

})

describe('results consumer routes review results (13283)', () => {
  async function consumerWith(handled: { ack: boolean }) {
    const redis = new FakeStreamRedis()
    const seen: string[] = []
    const consumer = new OneshotResultsConsumer({ redis, env: {}, pollMs: 5, postComment: async () => {},
      isReviewKey: isOneshotReviewKey,
      reviewResults: async event => { seen.push(event.id); return { ...handled, outcome: 'fixture', detail: 'fixture' } } })
    await consumer.ensureGroup()
    return { redis, seen, consumer }
  }

  test('an acknowledged review result is acked; a retry stays pending', async () => {
    for (const ack of [true, false]) {
      const { redis, seen, consumer } = await consumerWith({ ack })
      await redis.send('XADD', [ONESHOT_RESULTS_STREAM, '*', 'intake_entry_id', '1-0', 'id', 'job-1', 'status', 'done', 'requester', 'taskboard-dispatcher', 'idempotency_key', reviewIntakeKey(KEY)])
      const [outcome] = await consumer.pollOnce('>')
      expect(seen).toEqual(['job-1'])
      expect(outcome!.action).toBe(ack ? 'ignored' : 'failed')
      expect((await consumer.pollOnce('0')).length).toBe(ack ? 0 : 1)
    }
  })

  test('a foreign requester with a review key never reaches the review handler', async () => {
    const { redis, seen, consumer } = await consumerWith({ ack: true })
    await redis.send('XADD', [ONESHOT_RESULTS_STREAM, '*', 'id', 'job-2', 'status', 'done', 'requester', 'someone', 'idempotency_key', reviewIntakeKey(KEY)])
    expect((await consumer.pollOnce('>'))[0]).toMatchObject({ action: 'ignored', reason: 'unmatched_requester' })
    expect(seen).toEqual([])
  })
})

function reviewEvent() {
  return { schema: 'taskboard.event.v1', event_id: 'evt-1', event_type: 'task.review_requested', occurred_at: '2026-11-01T00:00:00Z',
    source: { system: 'openclawdev-taskboard', taskboard_url: 'http://taskboard.local', db_event_id: 1 },
    scope: { org_id: 1, project_id: 13, epic_id: 1, task_id: 13283 },
    idempotency: { task_id: 13283, fire_generation: 1, event_id: 'evt-1' },
    actor: { type: 'principal', agent: 'pm' },
    payload: { review_request_id: 901, role_key: 'code-reviewer', review_cycle: 1,
      review_request: { id: 901, task_id: 13283, cycle: 1, role_key: 'code-reviewer', status: 'active', commit_sha: HEAD,
        repo_owner: 'sample-owner', repo_name: 'alloyium', pr_number: 716 },
      task: { id: 13283, title: 'Fixture', status: 'Review' } } } as any
}

describe('dispatcher review routing (13283)', () => {
  function deps(decision: any, dispatch?: (input: any) => Promise<any>) {
    const marked: string[] = [], comments: string[] = [], dispatched: any[] = []
    return { marked, comments, dispatched, deps: {
      sender: { async send() { throw new Error('the Codex sender must not run for a queued review') } },
      idempotency: { async has() { return false }, async mark(key: string) { marked.push(key) } },
      runs: { async createOrReuse() { return null }, async getTaskBlockingStatus() { return false },
        async postComment(_t: number, _a: string, content: string) { comments.push(content) } },
      log: () => {},
      reviewRouting: {
        decide: async () => { if (decision instanceof Error) throw decision; return decision },
        dispatch: async (input: any) => { dispatched.push(input); return dispatch ? dispatch(input) : { ok: true, entryId: '9-0', duplicate: false, head: HEAD, spec: { role: 'code-reviewer' } } },
      },
    } as any }
  }

  test('unknown admission redelivery reads the claim before capacity and keeps the original peer', async () => {
    const h = deps(ONESHOT)
    let run: any = {id:1,status:'queued',dispatch_claim_allowed:true}, claims=0, pools=0, sends=0
    h.deps.runs.createOrReuse = async()=>{claims++; return {...run}}
    h.deps.runs.update = async(_id: number, patch: any)=>{Object.assign(run,patch)}
    h.deps.reviewRouting.peer = async()=>{pools++; return pools === 1 ? 'fixture-reviewer' : null}
    h.deps.reviewSender = {send:async()=>{sends++;return {ok:true,id:'publication'}}}
    h.deps.reviewAdmission = async()=>({kind:'unknown'})
    const opts = {defaultCwd:process.cwd(),resolveRepo:false}
    expect(await processTaskboardEvent(reviewEvent(),h.deps,opts)).toMatchObject({error:'review_admission_unknown'})
    run.dispatch_claim_allowed = false
    expect(await processTaskboardEvent(reviewEvent(),h.deps,opts)).toMatchObject({error:'review_admission_unknown'})
    expect([claims,pools,sends,h.dispatched.length]).toEqual([2,1,1,0])
    h.deps.reviewAdmission = async()=>({kind:'unavailable',reason:'capacity-unavailable'})
    expect(await processTaskboardEvent(reviewEvent(),h.deps,opts)).toMatchObject({action:'sent',delivery:'oneshot-queue'})
    expect([pools,sends,h.dispatched.length]).toEqual([1,1,1])
  })

  test('oneshot: the review goes to the queue with the request binding and the event is marked', async () => {
    const h = deps(ONESHOT)
    const result = await processTaskboardEvent(reviewEvent(), h.deps)
    expect(result).toMatchObject({ action: 'sent', delivery: 'oneshot-queue', message_id: '9-0', target: 'oneshot-queue:east,west' })
    expect(h.dispatched).toEqual([{ taskId: 13283, projectId: 13, requestId: 901, role: 'code-reviewer', eventId: 'evt-1',
      repo: 'sample-owner/alloyium', pr: 716, commitSha: HEAD, decision: ONESHOT }])
    expect(h.marked).toEqual(['evt-1'])
    expect(h.comments[0]).toContain('queued on the one-shot queue')
  })

  test('codex: the existing path runs (here it reports the unconfigured Codex reviewer)', async () => {
    const h = deps({ route: 'codex', revision: 78 })
    const result = await processTaskboardEvent(reviewEvent(), h.deps)
    expect(h.dispatched).toEqual([])
    expect(result).toMatchObject({ action: 'dispatch_failed', error: 'review_target_unconfigured' })
  })

  for (const kind of ['unavailable','unknown','accepted'] as const) test(`direct review admission ${kind}`,async()=>{
    const h=deps(ONESHOT),sent:any[]=[],writes:any[]=[]
    h.deps.reviewRouting.peer=async()=> 'fixture-reviewer'
    h.deps.reviewSender={send:async(_target:any,job:any)=>{sent.push(job);return {ok:true,id:'publication'}}}
    h.deps.runs.createOrReuse=async()=>({id:42,status:'queued'})
    h.deps.runs.update=async(_id:any,update:any)=>{writes.push(update)}
    h.deps.reviewAdmission=async()=>{expect(writes.some(w=>w.dispatch_message_id==='publication')).toBe(true);return {kind,reason:'budget-shed'}}
    const result=await processTaskboardEvent(reviewEvent(),h.deps,{defaultCwd:process.cwd(),resolveRepo:false})
    expect(sent).toHaveLength(1)
    if(kind==='unavailable'){expect(result).toMatchObject({action:'sent',delivery:'oneshot-queue'});expect(h.dispatched).toHaveLength(1)}
    if(kind==='unknown'){expect(result).toMatchObject({action:'dispatch_failed',error:'review_admission_unknown'});expect(h.dispatched).toHaveLength(0);expect(h.marked).toHaveLength(0)}
    if(kind==='accepted'){expect(result).toMatchObject({action:'sent',target:'fixture-reviewer'});expect(h.dispatched).toHaveLength(0)}
  })
  test('a configured Codex pool with no eligible peer never uses a legacy target',async()=>{
    const h=deps({route:'codex',revision:78})
    h.deps.reviewRouting.peer=async()=>null
    expect(await processTaskboardEvent(reviewEvent(),h.deps)).toMatchObject({action:'dispatch_failed',error:'review_peer_unavailable'})
    expect(h.dispatched).toHaveLength(0)
  })
  test('a capacity rejection cannot bypass a disabled queue route',async()=>{
    const h=deps({route:'codex',revision:78})
    h.deps.reviewRouting.peer=async()=> 'fixture-reviewer'
    h.deps.reviewSender={send:async()=>({ok:true,id:'publication'})}
    h.deps.reviewAdmission=async()=>({kind:'unavailable',reason:'capacity-unavailable'})
    expect(await processTaskboardEvent(reviewEvent(),h.deps,{defaultCwd:process.cwd(),resolveRepo:false})).toMatchObject({action:'dispatch_failed',error:'review_fallback_unconfigured'})
    expect(h.dispatched).toHaveLength(0)
  })
  test('a durable capacity rejection recovers queue fallback after restart',async()=>{
    const h=deps(ONESHOT)
    h.deps.reviewRouting.peer=async()=> 'fixture-reviewer'
    h.deps.runs.createOrReuse=async()=>({id:42,status:'endpoint_failed',failure_class:'endpoint_invalid_response',failure_detail:'budget-shed',dispatch_claim_allowed:false})
    expect(await processTaskboardEvent(reviewEvent(),h.deps)).toMatchObject({action:'sent',delivery:'oneshot-queue'})
    expect(h.dispatched).toHaveLength(1)
  })

  test('unknown: alert, no dispatch, the event stays unmarked for a repaired config', async () => {
    const h = deps({ route: 'unknown', reason: 'review_route_missing' })
    expect(await processTaskboardEvent(reviewEvent(), h.deps)).toMatchObject({ action: 'dispatch_failed', error: 'review_route_missing' })
    expect(h.dispatched).toEqual([])
    expect(h.marked).toEqual([])
    expect(h.comments[0]).toContain('needs attention: review_route_missing')
  })

  test('config unavailable: retry without an alert comment', async () => {
    const h = deps(new Error('review_route_config_unavailable'))
    expect(await processTaskboardEvent(reviewEvent(), h.deps)).toMatchObject({ action: 'dispatch_failed', error: 'review_route_config_unavailable' })
    expect(h.comments).toEqual([])
    expect(h.marked).toEqual([])
  })

  test('a refused dispatch alerts; a retryable one does not', async () => {
    const refused = deps(ONESHOT, async () => ({ ok: false, error: 'review_pull_request_closed', retryable: false }))
    expect(await processTaskboardEvent(reviewEvent(), refused.deps)).toMatchObject({ error: 'review_pull_request_closed' })
    expect(refused.comments).toHaveLength(1)
    const retry = deps(ONESHOT, async () => ({ ok: false, error: 'review_pull_request_unavailable', retryable: true }))
    expect(await processTaskboardEvent(reviewEvent(), retry.deps)).toMatchObject({ error: 'review_pull_request_unavailable' })
    expect(retry.comments).toEqual([])
    expect(retry.marked).toEqual([])
  })
})

describe('review wiring and PR lookup (13283)', () => {
  test('without signed config, a review writer or a live HTTP deadline there is no queue route', () => {
    const base = { env: {}, intakeRedis: new FakeStreamRedis(), commentedTtlSec: 60, log: () => {},
      runStore: { async submitReview() { return { action: 'submitted', verdict: 'APPROVE' } } } as any,
      executionResolver: resolver([]), httpDeadlineMs: async () => 1000 }
    expect(createOneshotReviewWiring(base)).toBeDefined()
    expect(createOneshotReviewWiring({ ...base, executionResolver: null })).toBeUndefined()
    expect(createOneshotReviewWiring({ ...base, runStore: {} as any })).toBeUndefined()
    expect(createOneshotReviewWiring({ ...base, httpDeadlineMs: undefined })).toBeUndefined()
  })

  test('the PR lookup reads head and base and refuses a PR of another repository', async () => {
    const fetchImpl = (async (url: string) => new Response(JSON.stringify(url.includes('/pulls/716')
      ? { state: 'open', head: { sha: HEAD.toUpperCase() }, base: { ref: 'release-01.10.06a', repo: { full_name: 'sample-owner/alloyium' } } }
      : { state: 'open', head: { sha: HEAD }, base: { ref: 'main', repo: { full_name: 'fork/alloyium' } } }))) as any
    const env = { FORGEJO_URL: 'https://forge.test' }
    expect(await readPullRequestState({ repo: 'sample-owner/alloyium', pr: 716 }, { env, fetchImpl, deadlineMs: 1000 }))
      .toEqual({ ok: true, head: HEAD, base: 'release-01.10.06a', open: true, draft: false })
    expect(await readPullRequestState({ repo: 'sample-owner/alloyium', pr: 717 }, { env, fetchImpl, deadlineMs: 1000 }))
      .toEqual({ ok: false, error: 'review_pull_request_invalid' })
    expect(await readPullRequestState({ repo: 'sample-owner/alloyium', pr: 716 }, { env: {}, fetchImpl, deadlineMs: 1000 }))
      .toEqual({ ok: false, error: 'review_forgejo_unconfigured' })
    expect(await readPullRequestState({ repo: 'sample-owner/alloyium', pr: 716 }, { env, fetchImpl: (async () => new Response('', { status: 502 })) as any, deadlineMs: 1000 }))
      .toEqual({ ok: false, error: 'review_pull_request_unavailable' })
    expect(await readPullRequestState({ repo: 'sample-owner/alloyium', pr: 716 }, { env, fetchImpl, deadlineMs: 0 }))
      .toEqual({ ok: false, error: 'review_http_deadline_invalid' })
  })
})


describe('canonical and native queue review binding', () => {
  for (const fault of ['none','request','role','repo','head','actor','native-head','unofficial','missing-native','unreadable','findings-zero','findings-oversize','reader-path','reader-url','reader-token','reader-cap','reader-deadline','missing-receipt-reader','missing-policy-reader','missing-taskboard-token']) {
    test(`role write gate: ${fault}`, async () => {
      const original = globalThis.fetch
      let writes=0, clears=0, submitted:any
      const spec=buildOneshotReviewSpec({key:KEY,repo:'fixture/project',pr:7,base:'release-fixture',endpoint:'east',priority:1})
      const receipt={id:'1-0',spec}
      const policy={actor:'merge-fixture',reviewers:{code:['code-fixture'],security:['security-fixture']},repos:{'fixture/project':{auto_merge:true,ci_jobs:['pr.yaml/unit'],ci_workflows:{'pr.yaml':workflow}}},max_pages:3,page_size:50,green_stall_ms:100,pending_stall_ms:100,fix_round_limit:2,ci_evidence_max_age_ms:60000}
      const request={id:KEY.requestId,task_id:KEY.taskId,role_key:KEY.role,commit_sha:HEAD,repo_owner:'fixture',repo_name:'project',pr_number:7}
      if(fault==='request')request.id++
      if(fault==='role')request.role_key='security-auditor'
      if(fault==='repo')request.repo_owner='other'
      if(fault==='head')request.commit_sha=MOVED
      try {
        globalThis.fetch=(async(url:any,opts:any)=>{
          const path=String(url)
          if(path.includes('/api/v2/')) {
            if(opts?.method==='POST'){writes++;submitted=JSON.parse(opts.body);return Response.json({id:8})}
            return Response.json(request)
          }
          if(fault==='unreadable')return new Response('',{status:503})
          if(path.includes('/reviews?'))return Response.json(path.includes('page=1') && fault!=='missing-native' ? [{id:9,body:'Native finding: validate the branch.',html_url:'https://forge.fixture/fixture/project/pulls/7#review-9',submitted_at:'2026-11-02T00:00:00Z',official:fault!=='unofficial',state:'APPROVED',commit_id:fault==='native-head'?MOVED:HEAD,user:{login:fault==='actor'?'other':'code-fixture'}}]:[])
          return Response.json({head:{sha:HEAD},base:{repo:{full_name:'fixture/project'}},user:{login:'author-fixture'}})
        }) as any
        const runStore=new TaskboardHttpRunStore('https://board.fixture','fixture',{TASKBOARD_REVIEW_TOKEN_CODE_REVIEWER:'role-fixture'},fault==='missing-taskboard-token'?'':'fixture-v2')
        const failures:Record<string,string>={'missing-taskboard-token':'review_request_token_unavailable','findings-zero':'review_findings_limit_invalid','findings-oversize':'review_findings_limit_invalid',
          'reader-path':'review_reader_config_invalid','reader-url':'review_reader_config_invalid','reader-token':'review_reader_unavailable','reader-cap':'review_reader_config_invalid','reader-deadline':'review_reader_unavailable',
          'missing-receipt-reader':'review_native_context_unavailable','missing-policy-reader':'review_native_context_unavailable'}
        const env={FORGEJO_URL:fault==='reader-path'?'https://forge.fixture/path':fault==='reader-url'?'invalid-origin':'https://forge.fixture',FORGEJO_TOKEN:fault==='reader-token'?'':'fixture',TASKBOARD_DISPATCH_ONESHOT_RECEIPT_TTL_SEC:'731',
          ...(fault==='reader-cap'?{TASKBOARD_DISPATCH_HTTP_MAX_RESPONSE_BYTES:'2147483648'}:{}),
          ...(fault.startsWith('findings-')?{TASKBOARD_DISPATCH_REVIEW_FINDINGS_MAX_CHARS:fault==='findings-zero'?'0':'5001'}:{})}
        if(fault==='missing-receipt-reader')runStore.reviewReceiptMatches=undefined as any
        const wiring=createOneshotReviewWiring({env,runStore,
          executionResolver:{config:fault==='missing-policy-reader'?undefined:async()=>({found:true,stale:false,fallback:false,wildcard_match:false,effective_revision:1,migration_mode:'store',value:policy})} as any,
          intakeRedis:{send:async(cmd:string,args:any[])=>{if(cmd==='GET')return JSON.stringify(receipt);if(cmd==='EVAL'){expect(args.at(-1)).toBe(731);clears++;return 1}return null}} as any,
          commentedTtlSec:60,log:()=>{},httpDeadlineMs:async()=>fault==='reader-deadline'?0:1000})!
        // Avoid a task comment HTTP call; the test observes the role write and receipt release.
        runStore.postComment=async()=>{}
        const result=await wiring.results(resultEvent())
        expect(writes).toBe(fault==='none'?1:0)
        if(fault==='none') {expect(submitted.findings_md).toContain('Native finding: validate the branch.');expect(submitted.findings_md).toContain('https://forge.fixture/fixture/project/pulls/7#review-9')}
        expect(clears).toBe(fault==='none'||failures[fault]?1:0)
        expect(result.outcome).toBe(fault==='none'?'verdict_recorded':failures[fault]?'alerted':'retry')
        if(failures[fault])expect(result.detail).toBe(failures[fault])
      } finally {globalThis.fetch=original}
    })
  }
})
