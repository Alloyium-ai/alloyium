// Synthetic redaction probes. Keep the test data out of real configuration.
function exampleUrl(protocol: string, user: string, value: string, host = 'example.test') {
  const url = new URL(protocol + '://' + host)
  url.username = user
  url.password = value
  return url.href.replace(/[/]$/, '')
}
import { describe, expect, test } from 'bun:test'
import {
  A2ACodexJobSender,
  buildCodexReplyComment,
  buildCodexJobRequest,
  buildTaskboardLaunchRequest,
  classifyCodexJobReply,
  describeTaskboardMessageFailure,
  extractTaskboardReviewResult,
  resolveRetryDelayMs,
  settleTaskboardMessage,
  TASKBOARD_DISPATCH_MAX_DELIVER,
  TASKBOARD_DISPATCH_RETRY_DELAY_DEFAULT_MS,
  InMemoryTaskboardAgentRunStore,
  MemoryIdempotencyStore,
  oneshotRunSettleSteps,
  pendingJobForSentResult,
  processTaskboardEvent as processTaskboardEventImpl,
  routeTaskboardEvent,
  TaskboardReplyHandler,
  TaskboardEventDispatcher,
  TaskboardHttpRunStore,
  type TaskboardEventEnvelope,
} from '../src/taskboard/taskboard_event_dispatcher.ts'
import { canonicalReviewRole, reviewTokenForRole } from '../src/taskboard/taskboard_review_tokens.ts'
import { AGENT_RUN_CLAIM_DEFAULT_LEASE_SECONDS } from '../src/taskboard/taskboard_agent_run_claim.ts'
import { validateSendArgs } from '../src/transport/a2a-channel.ts'
import { BLOB_KEY_PREFIX, resolveJobInput, sha256Hex, utf8ByteLength, type BlobRedis } from '../src/transport/output_transport.ts'
import {
  MemoryOneshotIntakeLedger,
  OneshotAwaitWatchdog,
  OneshotIntakeClient,
  OneshotResultsConsumer,
  ONESHOT_ANSWER_TIMEOUT_MS_DEFAULT,
  ONESHOT_ENDPOINT_REGISTRY,
  ONESHOT_COMMENTED_TTL_SEC_DEFAULT,
  ONESHOT_REQUESTER,
  ONESHOT_RESULTS_GROUP,
  ONESHOT_RESULTS_STREAM,
  buildOneshotIntakeSpec,
  oneshotAwaitKey,
  oneshotIdempotencyKey,
} from '../src/taskboard/taskboard_oneshot_queue.ts'
import {
  createOneshotDispatcherWiring,
  createOneshotRedisClients,
  oneshotRedisClientOptions,
  oneshotDispatchedAgentId,
  oneshotIntakeEntryId,
  oneshotPendingIntakeId,
  oneshotRecoveryTuple,
  resolveOneshotRedisUrl,
  type OneshotDispatcherRunStore,
  type TaskboardRunStore,
} from '../src/taskboard/taskboard_event_dispatcher.ts'
import type { TaskboardProjectRepoResolver } from '../src/taskboard/taskboard_project_repo_resolver.ts'
import { FakeStreamRedis } from './_fake_oneshot_redis.ts'

// Common test stores provide the current dependency probe in managed and local runs.
// The production missing-adapter refusal has a separate regression in dispatch_repair.
function processTaskboardEvent(...args: Parameters<typeof processTaskboardEventImpl>) {
  const [event, deps, opts] = args
  const runs: TaskboardRunStore = deps.runs ?? { async createOrReuse() { return null } }
  const adapter = runs.getTaskBlockingStatus ? runs : Object.assign(Object.create(runs), {
    async getTaskBlockingStatus() { return false },
  })
  return processTaskboardEventImpl(event, { ...deps, runs: adapter }, opts)
}

function toolResponse(body: Record<string, unknown>): Record<string, unknown> {
  return { content: [{ type: 'text', text: JSON.stringify(body) }] }
}

function inputBlobStore() {
  const store = new Map<string, string>()
  return {
    store,
    async get(key: string) { return store.get(key) ?? null },
    async send(cmd: string, args: string[]) {
      if (cmd === 'SET') { store.set(args[0]!, args[1]!); return 'OK' }
      if (cmd === 'DEL') return store.delete(args[0]!) ? 1 : 0
      throw new Error('unsupported command')
    },
  } as BlobRedis & { store: Map<string, string> }
}

function trackedInputBlobStore() {
  const base = inputBlobStore()
  const commands: string[] = []
  return {
    store: base.store,
    commands,
    get: base.get.bind(base),
    async send(cmd: string, args: string[]) {
      commands.push(cmd)
      return base.send(cmd, args)
    },
  }
}

function readyCapabilities(cwdRef: string, canAcceptJobs = true): Record<string, unknown> {
  return {
    ok: true,
    can_accept_jobs: canAcceptJobs,
    execution_policy: {
      admission: { ready: true, reason: 'ready', cwd_source: 'launch-worktree', cwd_ref: cwdRef, default_state: 'one', generation: 1 },
    },
  }
}

async function withEnv<T>(vars: Record<string, string | undefined>, fn: () => T | Promise<T>): Promise<T> {
  const previous: Record<string, string | undefined> = {}
  for (const [key, value] of Object.entries(vars)) {
    previous[key] = process.env[key]
    if (value == null) delete process.env[key]
    else process.env[key] = value
  }
  try {
    return await fn()
  } finally {
    for (const [key, value] of Object.entries(previous)) {
      if (value == null) delete process.env[key]
      else process.env[key] = value
    }
  }
}
// --- atomic agent-run claim fixtures -------------------------------------------------
const CLAIM_CLAIMANT = 'a2a-taskboard-dispatcher:test-claimant'
// The Taskboard mints `secrets.token_urlsafe(32)`; `AgentRunUpdate.claim_token` is min_length=32.
const CLAIM_TOKEN = Buffer.from(crypto.getRandomValues(new Uint8Array(32))).toString('base64url')

function claimOk(overrides: { run?: Record<string, unknown>; claim?: Record<string, unknown> } = {}) {
  const lease = new Date(Date.now() + 600_000).toISOString()
  return {
    status: 200,
    body: {
      contract_version: '1',
      run: {
        id: 4242,
        task_id: 10481,
        status: 'queued',
        claim_owner_id: CLAIM_CLAIMANT,
        claim_fencing_token: 1,
        claim_lease_expires_at: lease,
        ...overrides.run,
      },
      claim: {
        disposition: 'acquired',
        dispatch_allowed: true,
        lease_expires_at: lease,
        token: CLAIM_TOKEN,
        fencing_token: 1,
        ...overrides.claim,
      },
    },
  }
}

// The Taskboard mints a fresh token and rotates the fence on recovery.
const RECOVER_TOKEN = Buffer.from(crypto.getRandomValues(new Uint8Array(32))).toString('base64url')

/** `claim/recover` answers dispatch_allowed:false with a rotated fence. */
function recoverOk(fence: number) {
  const lease = new Date(Date.now() + 600_000).toISOString()
  return {
    status: 200,
    body: {
      contract_version: '1',
      run: {
        id: 4242, status: 'spawning', claim_owner_id: CLAIM_CLAIMANT,
        claim_fencing_token: fence, claim_lease_expires_at: lease,
      },
      claim: {
        disposition: 'recovered', dispatch_allowed: false,
        lease_expires_at: lease, token: RECOVER_TOKEN, fencing_token: fence,
      },
    },
  }
}

function claimRefused(disposition: string) {
  const lease = new Date(Date.now() + 60_000).toISOString()
  return {
    status: 200,
    body: {
      contract_version: '1',
      run: { id: 4242, task_id: 10481, status: 'running', claim_owner_id: 'another-dispatcher' },
      claim: { disposition, dispatch_allowed: false, lease_expires_at: lease },
    },
  }
}

/** Drive a real TaskboardHttpRunStore against scripted HTTP responses and record every request. */
async function withClaimFetch<T>(
  responses: Array<{ status: number; body: unknown }>,
  fn: (store: TaskboardHttpRunStore) => Promise<T>,
): Promise<{ calls: Array<{ url: string; method: string; body: any }>; result?: T; error: string }> {
  const originalFetch = globalThis.fetch
  const calls: Array<{ url: string; method: string; body: any }> = []
  let index = 0
  globalThis.fetch = (async (url: any, init: any) => {
    calls.push({
      url: String(url),
      method: String(init?.method ?? 'GET'),
      body: init?.body ? JSON.parse(String(init.body)) : undefined,
    })
    const next = responses[index++] ?? { status: 500, body: { detail: 'unexpected_extra_request' } }
    return new Response(JSON.stringify(next.body), {
      status: next.status,
      headers: { 'Content-Type': 'application/json' },
    })
  }) as typeof fetch
  try {
    const store = new TaskboardHttpRunStore('http://taskboard.local', 'dispatcher-token', {}, '', CLAIM_CLAIMANT)
    return { calls, result: await fn(store), error: '' }
  } catch (e) {
    return { calls, error: String(e) }
  } finally {
    globalThis.fetch = originalFetch
  }
}

function statusEvent(overrides: Partial<TaskboardEventEnvelope> = {}): TaskboardEventEnvelope {
  return {
    schema: 'taskboard.event.v1',
    event_id: 'tb-evt-10481-12',
    event_type: 'task.status_changed',
    occurred_at: '2026-06-19T13:00:00Z',
    source: {
      system: 'openclawdev-taskboard',
      taskboard_url: 'http://taskboard.local',
      db_event_id: 123,
    },
    scope: {
      org_id: 1,
      project_id: 2,
      epic_id: 10021,
      task_id: 10481,
    },
    idempotency: {
      task_id: 10481,
      fire_generation: 12,
      event_id: 'tb-evt-10481-12',
    },
    actor: { type: 'operator', agent: 'User' },
    payload: {
      from_status: 'Backlog',
      to_status: 'In Progress',
      task: {
        id: 10481,
        title: 'Improve MLB top1 model selection',
        description: 'Long taskboard body should stay on taskboard.',
        status: 'In Progress',
        agent: 'Developer',
        agent_id: 'codex-gw-pm',
        task_type: 'Feature',
        priority: 'High',
        source_ref: 'forgejo:example-team/example-network#branch',
      },
    },
    ...overrides,
  }
}

function reviewRequestEvent(overrides: Partial<TaskboardEventEnvelope> = {}): TaskboardEventEnvelope {
  return {
    schema: 'taskboard.event.v1',
    event_id: 'tb-review-10481-901',
    event_type: 'task.review_requested',
    occurred_at: '2026-06-19T14:00:00Z',
    source: {
      system: 'openclawdev-taskboard',
      taskboard_url: 'http://taskboard.local',
      db_event_id: 456,
    },
    scope: {
      org_id: 1,
      project_id: 2,
      epic_id: 10021,
      task_id: 10481,
    },
    idempotency: {
      task_id: 10481,
      fire_generation: 13,
      event_id: 'tb-review-10481-901',
    },
    actor: { type: 'principal', agent: 'codex-gw-pm' },
    payload: {
      review_request_id: 901,
      role_key: 'code-reviewer',
      review_type: 'code',
      min_approvals: 1,
      review_cycle: 1,
      review_request: {
        id: 901,
        task_id: 10481,
        workflow_step_id: 88,
        review_type: 'code',
        // Live review_requested payloads always carry the cycle, and the claim endpoint keys the
        // review identity on it. See the F1 tests below.
        cycle: 1,
        role_key: 'code-reviewer',
        status: 'active',
        commit_sha: 'bed858bb86385d3dd22e73aa4d5c5c0f2b7d0297',
      },
      task: {
        id: 10481,
        title: 'Improve MLB top1 model selection',
        description: 'Review the implementation branch.',
        status: 'Review',
        agent: 'Developer',
        agent_id: 'developer-agent',
        task_type: 'Feature',
        priority: 'High',
        latest_commit_sha: 'bed858bb86385d3dd22e73aa4d5c5c0f2b7d0297',
      },
    },
    ...overrides,
  }
}

// Transport tests use an authorized project and immutable Forgejo fixture.
async function processReviewTransportEvent(...args: Parameters<typeof processTaskboardEventImpl>) {
  const [event, deps, opts] = args
  const commit = String((event.payload as any).review_request.commit_sha)
  const original = globalThis.fetch
  return withEnv({ TASKBOARD_DISPATCH_DELIVERY: 'launch', TASKBOARD_DISPATCH_LAUNCH_REVIEW_REQUESTS: '1',
    TASKBOARD_DISPATCH_LAUNCH_WORKTREE: '1', FORGEJO_URL: 'https://forge.test',
    FORGEJO_TOKEN_PATH: undefined, FORGEJO_PUSH_TOKEN_PATH: undefined, FORGEJO_API_TOKEN: undefined,
    FORGEJO_TOKEN: undefined, TASKBOARD_DISPATCH_ONESHOT_FORGEJO_TOKEN_PATH: undefined,
    TASKBOARD_DISPATCH_ONESHOT_FORGEJO_TOKEN: undefined }, async () => {
    globalThis.fetch = (async (input: any, init: any) => String(input).startsWith('https://forge.test/api/v1/')
      ? Response.json(String(input).includes('/git/commits/') ? { sha: commit }
        : { full_name: 'org/review-repo', permissions: { pull: true } }) : original(input, init)) as typeof fetch
    // Explicit fixture deadline; production reads http_deadline_ms from the signed reliability row (12749).
    try { return await processTaskboardEvent(event, { httpDeadlineMs: async () => 5000, ...deps }, { ...opts,
      repoResolver: async () => ({ ok: true, project_id: event.scope.project_id!, source: 'runtime-config',
        launch_worktree: 'https://forge.test/org/review-repo.git@main' }) })
    } finally { globalThis.fetch = original }
  })
}

describe('taskboard event dispatcher routing', () => {
  test('self-development observes the start without admitting work, while review still routes', async () => {
    const event = statusEvent()
    ;(event.payload as any).task.development_mode = 'self'
    expect(routeTaskboardEvent(event)).toEqual({ action: 'observe', reason: 'self_development' })
    expect(await processTaskboardEvent(event, {
      runs: { createOrReuse: async () => { throw new Error('unexpected run claim') } },
      sender: { send: async () => { throw new Error('unexpected developer send') } },
    })).toMatchObject({ action: 'ignored', reason: 'self_development' })
    const review = reviewRequestEvent()
    ;(review.payload as any).task.development_mode = 'self'
    expect(routeTaskboardEvent(review, { reviewTarget: 'code-reviewer' }).action).toBe('dispatch')
    Object.assign((event.payload as any).task, { development_mode: 'invalid-mode' })
    expect(routeTaskboardEvent(event)).toEqual({ action: 'observe', reason: 'unsupported_development_mode' })
    Object.assign((event.payload as any).task, { development_mode: 'queued' })
    expect(routeTaskboardEvent(event).action).toBe('dispatch')
  })
  test('routes only task.status_changed events that move to In Progress', () => {
    const routed = routeTaskboardEvent(statusEvent())
    expect(routed.action).toBe('dispatch')
    if (routed.action !== 'dispatch') throw new Error('expected dispatch route')
    expect(routed.dispatch.task_id).toBe(10481)
    expect(routed.dispatch.fire_generation).toBe(12)

    expect(routeTaskboardEvent(statusEvent({ event_type: 'review.verdict_submitted' }))).toEqual({
      action: 'observe',
      reason: 'unsupported_event_type',
    })
    expect(routeTaskboardEvent({ schema: 'not-taskboard.event.v1' })).toEqual({
      action: 'observe',
      reason: 'unsupported_schema',
    })
  })

  test('routes task.review_requested events to a role-specific reviewer target', () => {
    const previous = process.env.TASKBOARD_DISPATCH_REVIEW_AGENT_ID_CODE_REVIEWER
    process.env.TASKBOARD_DISPATCH_REVIEW_AGENT_ID_CODE_REVIEWER = 'code-reviewer'
    try {
      const routed = routeTaskboardEvent(reviewRequestEvent(), { defaultAgentId: 'codex-gw-pm' })
      expect(routed.action).toBe('dispatch')
      if (routed.action !== 'dispatch') throw new Error('expected dispatch route')
      expect(routed.dispatch.task_id).toBe(10481)
      expect(routed.dispatch.fire_generation).toBe(13)
      expect(routed.dispatch.target_agent_id).toBe('code-reviewer')
    } finally {
      if (previous == null) delete process.env.TASKBOARD_DISPATCH_REVIEW_AGENT_ID_CODE_REVIEWER
      else process.env.TASKBOARD_DISPATCH_REVIEW_AGENT_ID_CODE_REVIEWER = previous
    }
  })

  test('fails closed when a review request has no reviewer target', () => {
    const previous = process.env.TASKBOARD_DISPATCH_REVIEW_AGENT_ID
    const previousRole = process.env.TASKBOARD_DISPATCH_REVIEW_AGENT_ID_CODE_REVIEWER
    delete process.env.TASKBOARD_DISPATCH_REVIEW_AGENT_ID
    delete process.env.TASKBOARD_DISPATCH_REVIEW_AGENT_ID_CODE_REVIEWER
    try {
      expect(routeTaskboardEvent(reviewRequestEvent(), { defaultAgentId: 'codex-gw-pm' })).toEqual({
        action: 'observe',
        reason: 'review_target_unconfigured',
      })
    } finally {
      if (previous == null) delete process.env.TASKBOARD_DISPATCH_REVIEW_AGENT_ID
      else process.env.TASKBOARD_DISPATCH_REVIEW_AGENT_ID = previous
      if (previousRole == null) delete process.env.TASKBOARD_DISPATCH_REVIEW_AGENT_ID_CODE_REVIEWER
      else process.env.TASKBOARD_DISPATCH_REVIEW_AGENT_ID_CODE_REVIEWER = previousRole
    }
  })

  test('role-key placeholders still use review target env routing', () => {
    const previous = process.env.TASKBOARD_DISPATCH_REVIEW_AGENT_ID_CODE_REVIEWER
    process.env.TASKBOARD_DISPATCH_REVIEW_AGENT_ID_CODE_REVIEWER = 'codex-review-gw'
    try {
      const event = reviewRequestEvent({
        payload: {
          ...reviewRequestEvent().payload,
          target_agent_id: 'code-reviewer',
          reviewer_agent_id: 'code-reviewer',
          review_request: {
            ...(reviewRequestEvent().payload as any).review_request,
            agent_id: 'code-reviewer',
            reviewer_agent_id: 'code-reviewer',
          },
        },
      })
      const routed = routeTaskboardEvent(event, { defaultAgentId: 'codex-gw-pm' })
      expect(routed.action).toBe('dispatch')
      if (routed.action !== 'dispatch') throw new Error('expected dispatch route')
      expect(routed.dispatch.target_agent_id).toBe('codex-review-gw')
    } finally {
      if (previous == null) delete process.env.TASKBOARD_DISPATCH_REVIEW_AGENT_ID_CODE_REVIEWER
      else process.env.TASKBOARD_DISPATCH_REVIEW_AGENT_ID_CODE_REVIEWER = previous
    }
  })

  test('role-key placeholders fail closed when review target env is absent', () => {
    const previous = process.env.TASKBOARD_DISPATCH_REVIEW_AGENT_ID
    const previousRole = process.env.TASKBOARD_DISPATCH_REVIEW_AGENT_ID_CODE_REVIEWER
    delete process.env.TASKBOARD_DISPATCH_REVIEW_AGENT_ID
    delete process.env.TASKBOARD_DISPATCH_REVIEW_AGENT_ID_CODE_REVIEWER
    try {
      const event = reviewRequestEvent({
        payload: {
          ...reviewRequestEvent().payload,
          target_agent_id: 'code-reviewer',
          reviewer_agent_id: 'code-reviewer',
          review_request: {
            ...(reviewRequestEvent().payload as any).review_request,
            agent_id: 'code-reviewer',
            reviewer_agent_id: 'code-reviewer',
          },
        },
      })
      expect(routeTaskboardEvent(event, { defaultAgentId: 'codex-gw-pm' })).toEqual({
        action: 'observe',
        reason: 'review_target_unconfigured',
      })
    } finally {
      if (previous == null) delete process.env.TASKBOARD_DISPATCH_REVIEW_AGENT_ID
      else process.env.TASKBOARD_DISPATCH_REVIEW_AGENT_ID = previous
      if (previousRole == null) delete process.env.TASKBOARD_DISPATCH_REVIEW_AGENT_ID_CODE_REVIEWER
      else process.env.TASKBOARD_DISPATCH_REVIEW_AGENT_ID_CODE_REVIEWER = previousRole
    }
  })


  test('explicit reviewer_agent_id passes through only when it matches operator routing', () => {
    const previous = process.env.TASKBOARD_DISPATCH_REVIEW_AGENT_ID_CODE_REVIEWER
    process.env.TASKBOARD_DISPATCH_REVIEW_AGENT_ID_CODE_REVIEWER = 'code-reviewer-env'
    try {
      const event = reviewRequestEvent({
        payload: {
          ...reviewRequestEvent().payload,
          reviewer_agent_id: 'code-reviewer-env',
        },
      })
      const routed = routeTaskboardEvent(event)
      expect(routed.action).toBe('dispatch')
      if (routed.action !== 'dispatch') throw new Error('expected dispatch route')
      expect(routed.dispatch.target_agent_id).toBe('code-reviewer-env')
    } finally {
      if (previous == null) delete process.env.TASKBOARD_DISPATCH_REVIEW_AGENT_ID_CODE_REVIEWER
      else process.env.TASKBOARD_DISPATCH_REVIEW_AGENT_ID_CODE_REVIEWER = previous
    }
  })

  test('rejects arbitrary event-provided reviewer identities', async () => {
    await withEnv({
      TASKBOARD_DISPATCH_REVIEW_AGENT_ID_CODE_REVIEWER: 'code-reviewer-env',
      TASKBOARD_DISPATCH_REVIEW_AGENT_ID: undefined,
    }, async () => {
      const event = reviewRequestEvent({
        payload: { ...reviewRequestEvent().payload, reviewer_agent_id: 'unapproved-reviewer' },
      })
      expect(routeTaskboardEvent(event)).toEqual({ action: 'observe', reason: 'review_target_unconfigured' })
    })
  })

  test('normalizes supported aliases and routes every canonical review role', async () => {
    await withEnv({
      TASKBOARD_DISPATCH_REVIEW_AGENT_ID_CODE_REVIEWER: 'agent-code-reviewer',
      TASKBOARD_DISPATCH_REVIEW_AGENT_ID_SECURITY_AUDITOR: 'agent-security-auditor',
      TASKBOARD_DISPATCH_REVIEW_AGENT_ID_QA: 'agent-qa',
    }, async () => {
      const cases = [
        ['reviewer', 'code-reviewer', 'agent-code-reviewer'],
        ['security_auditor', 'security-auditor', 'agent-security-auditor'],
        ['qa-agent', 'qa', 'agent-qa'],
      ] as const
      for (const [alias, canonical, target] of cases) {
        const event = reviewRequestEvent({
          payload: {
            ...reviewRequestEvent().payload,
            role_key: alias,
            reviewer_agent_id: alias,
            review_request: { ...(reviewRequestEvent().payload as any).review_request, role_key: alias },
          },
        })
        const routed = routeTaskboardEvent(event)
        expect(canonicalReviewRole(alias)).toBe(canonical)
        expect(routed.action).toBe('dispatch')
        if (routed.action !== 'dispatch') throw new Error('expected dispatch route')
        expect(routed.dispatch.target_agent_id).toBe(target)
      }
    })
  })
})

describe('taskboard review writeback outcomes', () => {
  const submission = {
    verdict: 'APPROVE' as const,
    commit_sha: 'bed858bb86385d3dd22e73aa4d5c5c0f2b7d0297',
    findings_md: 'Reviewed.',
    findings: [],
  }

  test('canonical aliases select only their role credential', () => {
    const tokens = {
      TASKBOARD_REVIEW_TOKEN_QA: 'qa-token',
      TASKBOARD_REVIEW_TOKEN_CODE_REVIEWER: 'review-token',
    }
    expect(reviewTokenForRole('qa-agent', tokens)).toBe('qa-token')
    expect(reviewTokenForRole('reviewer', tokens)).toBe('review-token')
    expect(reviewTokenForRole('arbitrary-role', tokens)).toBeNull()
  })

  test('distinguishes missing role credentials without attempting transport', async () => {
    const store = new TaskboardHttpRunStore('http://taskboard.local', null, {})
    expect(await store.submitReview(901, 'qa-agent', submission)).toEqual({
      action: 'blocked',
      reason: 'missing_role_credential',
      role: 'qa',
    })
  })

  test('persists missing-credential writeback as durable retryable state without a duplicate-prone comment', async () => {
    const updates: any[] = []
    const comments: any[] = []
    const handler = new TaskboardReplyHandler({
      runs: {
        async createOrReuse() { return null },
        async update(runId, update) { updates.push({ runId, update }) },
        async postComment(taskId, agent, content) { comments.push({ taskId, agent, content }) },
        async submitReview() { return { action: 'blocked', reason: 'missing_role_credential', role: 'qa' } },
      },
    })
    handler.track({
      corr: 'review-msg-qa',
      job_id: 'tb-review-10481-901',
      thread_key: 'taskboard:task:10481:review:qa:901',
      event_id: 'tb-review-10481-901',
      task_id: 10481,
      agent_run_id: 62,
      target: 'agent-qa',
      review_request_id: 901,
      review_role_key: 'qa',
      review_commit_sha: submission.commit_sha,
    })
    await handler.handleInbound(JSON.stringify({
      schema: 'codex.job.completed.v1',
      job_id: 'tb-review-10481-901',
      status: 'completed',
      output: JSON.stringify({ taskboard_review_result: submission }),
    }), { feed: 'a2a', kind: 'direct', type: 'reply', corr: 'review-msg-qa', from: 'agent-qa', thread: 'taskboard:task:10481:review:qa:901' })

    expect(updates.at(-1)).toEqual({
      runId: 62,
      update: {
        status: 'running',
        failure_class: 'review_writeback_pending',
        failure_detail: 'action=blocked reason=missing_role_credential role=qa',
        review_writeback_verdict: 'APPROVE',
        review_writeback_commit_sha: submission.commit_sha,
        review_writeback_commitless: false,
        review_writeback_findings_md: `Reviewer: agent-qa\nJob: tb-review-10481-901\nReviewed head: ${submission.commit_sha}\n\nReviewed.`,
        review_writeback_findings_json: '[]',
      },
    })
    expect(comments).toEqual([])
  })

  test('treats an exact duplicate review as idempotent success', async () => {
    const originalFetch = globalThis.fetch
    const calls: Array<{ method: string; path: string; auth: string | null }> = []
    globalThis.fetch = (async (url: RequestInfo | URL, init?: RequestInit) => {
      const path = new URL(String(url)).pathname
      const method = init?.method ?? 'GET'
      calls.push({ method, path, auth: new Headers(init?.headers).get('authorization') })
      if (method === 'POST') return Response.json({ error: 'duplicate_review', existing_review: { id: 999 } }, { status: 409 })
      if (path === '/api/v2/review-requests/901') return Response.json({ id: 901, role_key: 'code-reviewer', commit_sha: submission.commit_sha })
      return Response.json({ items: [{
        id: 777,
        review_request_id: 901,
        role_key: 'code-reviewer',
        verdict: 'APPROVE',
        commit_sha: submission.commit_sha,
      }] })
    }) as typeof fetch
    try {
      const store = new TaskboardHttpRunStore('http://taskboard.local', null, { TASKBOARD_REVIEW_TOKEN_CODE_REVIEWER: 'opaque' })
      expect(await store.submitReview(901, 'reviewer', submission)).toEqual({
        action: 'idempotent',
        verdict: 'APPROVE',
        review_id: 777,
      })
      expect(calls).toEqual([
        { method: 'POST', path: '/api/v2/review-requests/901/reviews', auth: 'Bearer opaque' },
        { method: 'GET', path: '/api/v2/review-requests/901', auth: 'Bearer opaque' },
        { method: 'GET', path: '/api/v2/review-requests/901/reviews', auth: 'Bearer opaque' },
      ])
    } finally {
      globalThis.fetch = originalFetch
    }
  })

  test('keeps mismatched duplicate reviews as server conflicts', async () => {
    const originalFetch = globalThis.fetch
    globalThis.fetch = (async (url: RequestInfo | URL, init?: RequestInit) => {
      const path = new URL(String(url)).pathname
      if ((init?.method ?? 'GET') === 'POST') {
        return Response.json({ error: 'duplicate_review', existing_review: { id: 777, verdict: 'APPROVE' } }, { status: 409 })
      }
      if (path === '/api/v2/review-requests/901') return Response.json({ id: 901, role_key: 'code-reviewer', commit_sha: submission.commit_sha })
      return Response.json({ items: [{
        id: 777,
        review_request_id: 999,
        role_key: 'qa',
        verdict: 'APPROVE',
        commit_sha: submission.commit_sha,
      }] })
    }) as typeof fetch
    try {
      const store = new TaskboardHttpRunStore('http://taskboard.local', null, { TASKBOARD_REVIEW_TOKEN_CODE_REVIEWER: 'opaque' })
      expect(await store.submitReview(901, 'code-reviewer', submission)).toEqual({
        action: 'conflict',
        reason: 'server_conflict',
        status: 409,
      })
    } finally {
      globalThis.fetch = originalFetch
    }
  })

  test('classifies transport failures without exposing transport detail', async () => {
    const originalFetch = globalThis.fetch
    globalThis.fetch = (async () => { throw new Error('request contained a sensitive URL') }) as typeof fetch
    try {
      const store = new TaskboardHttpRunStore('http://taskboard.local', null, { TASKBOARD_REVIEW_TOKEN_QA: 'opaque' })
      expect(await store.submitReview(901, 'qa', submission)).toEqual({ action: 'failed', reason: 'transport_failure' })
    } finally {
      globalThis.fetch = originalFetch
    }
  })

  test('returns successful writeback metadata', async () => {
    const originalFetch = globalThis.fetch
    globalThis.fetch = (async () => new Response(JSON.stringify({ id: 778 }), {
      status: 201,
      headers: { 'Content-Type': 'application/json' },
    })) as typeof fetch
    try {
      const store = new TaskboardHttpRunStore('http://taskboard.local', null, { TASKBOARD_REVIEW_TOKEN_QA: 'opaque' })
      expect(await store.submitReview(901, 'tester', submission)).toEqual({
        action: 'submitted',
        verdict: 'APPROVE',
        review_id: 778,
      })
    } finally {
      globalThis.fetch = originalFetch
    }
  })
})

describe('taskboard Codex job construction', () => {
  test('builds stable full-access codex.job.request.v1 payload with task context', async () => {
    const event = statusEvent()
    const route = routeTaskboardEvent(event)
    if (route.action !== 'dispatch') throw new Error('expected dispatch route')

    const job = buildCodexJobRequest(route.dispatch, { cwd: '/home/dev/git', agentRunId: 55 })
    expect(job).toMatchObject({
      schema: 'codex.job.request.v1',
      job_id: 'tb-10481-12',
      thread_key: 'taskboard:task:10481:run:12',
      cwd: '/home/dev/git',
      sandbox: 'danger-full-access',
      approval_policy: 'never',
      task_id: 10481,
      agent_run_id: 55,
      event_id: 'tb-evt-10481-12',
      taskboard_url: 'http://taskboard.local',
      task_context: {
        taskboard_url: 'http://taskboard.local',
        task_id: 10481,
        agent_run_id: 55,
        event_id: 'tb-evt-10481-12',
        fire_generation: 12,
        title: 'Improve MLB top1 model selection',
        agent_id: 'codex-gw-pm',
      },
    })
    expect(job.input[0].text).toContain('Task #10481')
    expect(job.input[0].text).toContain('tb-evt-10481-12')

    const sent: any[] = []
    const dispatcher = new TaskboardEventDispatcher({
      cwd: '/home/dev/git',
      hooks: {
        prepareAgentRun: () => ({ action: 'dispatch', agent_run_id: 55 }),
      },
      sendJob: (input) => {
        sent.push(input)
        return { ok: true, id: 'a2a-msg-1' }
      },
    })
    const result = await dispatcher.handle(event)
    expect(result.action).toBe('dispatched')
    expect(sent).toHaveLength(1)
    expect(sent[0].target_agent_id).toBe('codex-gw-pm')
    expect(sent[0].job).toMatchObject({ job_id: 'tb-10481-12', agent_run_id: 55 })
  })

  test('uses configured default target when task.agent_id is absent', async () => {
    const event = statusEvent({
      payload: {
        from_status: 'Backlog',
        to_status: 'In Progress',
        task: { id: 10481, title: 'No explicit agent', status: 'In Progress' },
      },
    })
    const sent: any[] = []
    const dispatcher = new TaskboardEventDispatcher({
      defaultAgentId: 'codex-default-gw',
      cwd: '/home/dev/git',
      hooks: { prepareAgentRun: () => ({ action: 'dispatch' }) },
      sendJob: (input) => {
        sent.push(input)
        return { ok: true }
      },
    })
    await dispatcher.handle(event)
    expect(sent[0].target_agent_id).toBe('codex-default-gw')
  })

  test('builds review-request jobs with review context and a role-specific thread', async () => {
    const previous = process.env.TASKBOARD_DISPATCH_REVIEW_AGENT_ID_CODE_REVIEWER
    const previousModel = process.env.TASKBOARD_DISPATCH_REVIEW_MODEL_CODE_REVIEWER
    const previousEndpoint = process.env.TASKBOARD_DISPATCH_REVIEW_ENDPOINT_CODE_REVIEWER
    process.env.TASKBOARD_DISPATCH_REVIEW_AGENT_ID_CODE_REVIEWER = 'code-reviewer'
    process.env.TASKBOARD_DISPATCH_REVIEW_MODEL_CODE_REVIEWER = 'operator-pinned-model'
    process.env.TASKBOARD_DISPATCH_REVIEW_ENDPOINT_CODE_REVIEWER = 'operator-pinned-endpoint'
    try {
      const event = reviewRequestEvent({
        payload: {
          ...reviewRequestEvent().payload,
          reviewer_model: 'event-selected-model',
          reviewer_endpoint_id: 'event-selected-endpoint',
        },
      })
      const route = routeTaskboardEvent(event, { defaultAgentId: 'codex-gw-pm' })
      if (route.action !== 'dispatch') throw new Error('expected dispatch route')

      const job = buildCodexJobRequest(route.dispatch, { cwd: '/home/dev/git', agentRunId: 56 })
      expect(job).toMatchObject({
        schema: 'codex.job.request.v1',
        job_id: 'tb-review-10481-901',
        thread_key: 'taskboard:task:10481:review:code-reviewer:901',
        cwd: '/home/dev/git',
        sandbox: 'danger-full-access',
        approval_policy: 'never',
        task_id: 10481,
        agent_run_id: 56,
        event_id: 'tb-review-10481-901',
        task_context: {
          task_id: 10481,
          agent_run_id: 56,
          event_id: 'tb-review-10481-901',
          event_type: 'task.review_requested',
          fire_generation: 13,
          review_request_id: 901,
          review_role_key: 'code-reviewer',
          reviewer_model: 'operator-pinned-model',
          reviewer_endpoint_id: 'operator-pinned-endpoint',
          reviewer_profile_role: 'code-reviewer',
          reviewer_profile_id: 'code-reviewer',
          reviewer_profile_required: true,
        },
        model: 'operator-pinned-model',
        endpoint_id: 'operator-pinned-endpoint',
      })
      expect(job.input[0].text).toContain('A taskboard review request was routed')
      expect(job.input[0].text).toContain('Review request ID: 901')
      expect(job.input[0].text).toContain('Review role: code-reviewer')
      expect(job.input[0].text).toContain('taskboard_review_result')
      expect(job.input[0].text).toContain('bed858bb86385d3dd22e73aa4d5c5c0f2b7d0297')

      expect(() => buildCodexJobRequest(route.dispatch)).toThrow('taskboard_dispatch_cwd_required')
    } finally {
      if (previous == null) delete process.env.TASKBOARD_DISPATCH_REVIEW_AGENT_ID_CODE_REVIEWER
      else process.env.TASKBOARD_DISPATCH_REVIEW_AGENT_ID_CODE_REVIEWER = previous
      if (previousModel == null) delete process.env.TASKBOARD_DISPATCH_REVIEW_MODEL_CODE_REVIEWER
      else process.env.TASKBOARD_DISPATCH_REVIEW_MODEL_CODE_REVIEWER = previousModel
      if (previousEndpoint == null) delete process.env.TASKBOARD_DISPATCH_REVIEW_ENDPOINT_CODE_REVIEWER
      else process.env.TASKBOARD_DISPATCH_REVIEW_ENDPOINT_CODE_REVIEWER = previousEndpoint
    }
  })

  test('review request commit takes precedence over a newer task head and is structured in context', async () => {
    await withEnv({ TASKBOARD_DISPATCH_REVIEW_AGENT_ID_CODE_REVIEWER: 'agent-code-reviewer' }, () => {
      const base = reviewRequestEvent()
      const event = reviewRequestEvent({ payload: {
        ...(base.payload as any),
        task: { ...(base.payload as any).task, latest_commit_sha: 'newer-task-head' },
        review_request: { ...(base.payload as any).review_request, commit_sha: 'bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb' },
      } })
      const route = routeTaskboardEvent(event)
      if (route.action !== 'dispatch') throw new Error('expected dispatch')
      const job = buildCodexJobRequest(route.dispatch, { cwd: '/project/repo' })
      expect(job.task_context?.review_commit_sha).toBe('bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb')
      expect(job.input[0].text).toContain('bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb')
      expect(job.input[0].text).toContain('Commit SHA: bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb')
    })
  })

  test('fails closed instead of substituting mutable task head when request commit is absent', async () => {
    await withEnv({ TASKBOARD_DISPATCH_REVIEW_AGENT_ID_CODE_REVIEWER: 'agent-code-reviewer' }, () => {
      const base = reviewRequestEvent()
      const event = reviewRequestEvent({ payload: {
        ...(base.payload as any),
        task: { ...(base.payload as any).task, latest_commit_sha: 'mutable-task-head' },
        review_request: { ...(base.payload as any).review_request, commit_sha: undefined, linked_commit_sha: undefined },
      } })
      expect(routeTaskboardEvent(event)).toEqual({ action: 'observe', reason: 'review_commit_unbound' })
    })
  })

  test('commit-less review prompt omits commit_sha instead of asking for current head', async () => {
    await withEnv({ TASKBOARD_DISPATCH_REVIEW_AGENT_ID_CODE_REVIEWER: 'agent-code-reviewer' }, () => {
      const base = reviewRequestEvent()
      const event = reviewRequestEvent({ payload: {
        ...(base.payload as any),
        task: { ...(base.payload as any).task, latest_commit_sha: undefined, commit_sha: undefined },
        review_request: { ...(base.payload as any).review_request, commit_sha: undefined, linked_commit_sha: undefined, commitless: true },
      } })
      const route = routeTaskboardEvent(event)
      if (route.action !== 'dispatch') throw new Error('expected dispatch')
      const job = buildCodexJobRequest(route.dispatch, { cwd: '/project/repo' })
      expect(job.task_context?.review_commit_sha).toBeUndefined()
      expect(job.input[0].text).not.toContain('<task latest_commit_sha>')
    })
  })

  test('QA jobs preserve canonical role, correlation, commit, and reply routing end to end', async () => {
    await withEnv({ TASKBOARD_DISPATCH_REVIEW_AGENT_ID_QA: 'agent-qa' }, async () => {
      const event = reviewRequestEvent({
        payload: {
          ...reviewRequestEvent().payload,
          role_key: 'qa-agent',
          reviewer_agent_id: 'qa-agent',
          review_request: { ...(reviewRequestEvent().payload as any).review_request, role_key: 'qa-agent' },
        },
      })
      const route = routeTaskboardEvent(event)
      if (route.action !== 'dispatch') throw new Error('expected dispatch route')
      const job = buildCodexJobRequest(route.dispatch, {
        cwd: '/home/dev/git',
        agentRunId: 60,
        replyTo: 'taskboard-dispatcher',
      })
      expect(job).toMatchObject({
        job_id: 'tb-review-10481-901',
        thread_key: 'taskboard:task:10481:review:qa:901',
        reply_to: 'taskboard-dispatcher',
        task_id: 10481,
        event_id: 'tb-review-10481-901',
        task_context: {
          task_id: 10481,
          review_request_id: 901,
          review_role_key: 'qa',
        },
      })
      expect(job.input[0].text).toContain('Review role: qa')
      expect(job.input[0].text).toContain('bed858bb86385d3dd22e73aa4d5c5c0f2b7d0297')
    })
  })
})

describe('taskboard dispatcher project repo resolution', () => {
  test('missing review targets create one durable sanitized failure and remain retryable', async () => {
    await withEnv({
      TASKBOARD_DISPATCH_REVIEW_AGENT_ID: undefined,
      TASKBOARD_DISPATCH_REVIEW_AGENT_ID_QA: undefined,
    }, async () => {
      const event = reviewRequestEvent({
        payload: {
          ...reviewRequestEvent().payload,
          role_key: 'qa-agent',
          reviewer_agent_id: 'qa-agent',
          review_request: { ...(reviewRequestEvent().payload as any).review_request, role_key: 'qa-agent' },
        },
      })
      const updates: any[] = []
      const comments: any[] = []
      const idempotencyMarks: string[] = []
      const run: any = { id: 61, status: 'queued' }
      let sendCalls = 0
      const deps = {
        sender: { async send() { sendCalls++; return { ok: true } } },
        idempotency: {
          has() { return false },
          mark(key: string) { idempotencyMarks.push(key) },
        },
        runs: {
          async createOrReuse() { return { ...run } },
          async update(id: number, update: Record<string, unknown>) { updates.push({ id, update }); Object.assign(run, update) },
          async postComment(taskId: number, agent: string, content: string) { comments.push({ taskId, agent, content }) },
        },
      }

      const first = await processTaskboardEvent(event, deps)
      const second = await processTaskboardEvent(event, deps)

      expect(first).toMatchObject({ action: 'dispatch_failed', error: 'review_target_unconfigured', agent_run_id: 61 })
      expect(second).toMatchObject({ action: 'dispatch_failed', error: 'review_target_unconfigured', agent_run_id: 61 })
      expect(sendCalls).toBe(0)
      expect(idempotencyMarks).toEqual([])
      expect(updates.at(-1)).toMatchObject({
        update: {
          status: 'preflight_failed',
          failure_class: 'review_target_unconfigured',
          failure_detail: 'No operator-configured reviewer target for canonical role qa',
        },
      })
      expect(comments).toHaveLength(1)
      expect(comments[0].content).toContain('Role: qa')
      expect(comments[0].content).toContain('TASKBOARD_DISPATCH_REVIEW_AGENT_ID_QA')
      expect(comments[0].content).not.toContain('Bearer')
    })
  })

  test('resolves project 3 to a local mounted cwd before sending', async () => {
    const event = statusEvent({
      scope: { org_id: 1, project_id: 3, epic_id: 10021, task_id: 10481 },
    })
    const sent: any[] = []
    const result = await processTaskboardEvent(event, {
      sender: {
        async send(target, job) {
          sent.push({ target, job })
          return { ok: true, id: 'a2a-msg-local' }
        },
      },
    }, {
      resolveRepo: true,
      repoResolver: async ({ projectId }) => ({
        ok: true,
        project_id: projectId ?? 0,
        cwd: '/project/example-network',
        source: 'project-repo-name',
      }),
    })

    expect(result).toMatchObject({ action: 'sent', target: 'codex-gw-pm' })
    expect(sent).toHaveLength(1)
    expect(sent[0].job.cwd).toBe('/project/example-network')
  })

  test('fails closed without sending when project repo resolution fails', async () => {
    const updates: any[] = []
    let sendCalls = 0
    const event = statusEvent({ scope: { org_id: 1, project_id: 3, epic_id: 10021, task_id: 10481 } })
    const result = await processTaskboardEvent(event, {
      sender: {
        async send() {
          sendCalls++
          return { ok: true }
        },
      },
      runs: {
        async createOrReuse() { return { id: 44 } },
        async update(id, update) { updates.push({ id, update }) },
      },
    }, {
      resolveRepo: true,
      repoResolver: async ({ projectId }) => ({
        ok: false,
        project_id: projectId,
        error: 'repo_resolution_failed',
        detail: 'no project repo mapping',
      }),
    })

    expect(sendCalls).toBe(0)
    expect(result).toMatchObject({ action: 'dispatch_failed', error: 'repo_resolution_failed', agent_run_id: 44 })
    expect(updates.at(-1)).toMatchObject({
      id: 44,
      update: { status: 'preflight_failed', failure_class: 'repo_resolution_failed' },
    })
  })

  test('launch mode carries a canonical remote repo source when no local checkout exists', async () => {
    await withEnv({ TASKBOARD_DISPATCH_DELIVERY: 'launch' }, async () => {
      const event = statusEvent({ scope: { org_id: 1, project_id: 15, epic_id: 10094, task_id: 10880 } })
      const sent: any[] = []
      const result = await processTaskboardEvent(event, {
        sender: {
          async send(target, job) {
            sent.push({ target, job })
            return { ok: true, id: 'a2a-msg-remote' }
          },
        },
      }, {
        resolveRepo: true,
        repoResolver: async ({ projectId, allowRemoteGit }) => {
          expect(allowRemoteGit).toBe(true)
          return {
            ok: true,
            project_id: projectId ?? 0,
            launch_worktree: 'http://forgejo.local/example-team/example-analysis.git@main',
            source: 'project-git-url',
          }
        },
      })

      expect(result).toMatchObject({ action: 'sent' })
      expect(sent[0].job).toMatchObject({
        launch_worktree: 'http://forgejo.local/example-team/example-analysis.git@main',
      })
      expect(sent[0].job.cwd).toBeUndefined()
    })
  })
})

describe('A2A taskboard job sender', () => {
  test('fails before send when target peer is absent', async () => {
    const route = routeTaskboardEvent(statusEvent())
    if (route.action !== 'dispatch') throw new Error('expected dispatch route')
    const job = buildCodexJobRequest(route.dispatch, { cwd: '/project/example-network' })
    const calls: Array<{ name: string; args: Record<string, unknown> }> = []
    const sender = new A2ACodexJobSender({
      async callTool(name: string, args: Record<string, unknown>) {
        calls.push({ name, args })
        if (name === 'a2a_peer_capabilities') {
          return { content: [{ type: 'text', text: JSON.stringify({ ok: false, error: 'peer_not_found' }) }] }
        }
        return { content: [{ type: 'text', text: JSON.stringify({ ok: true, id: 'unexpected-send' }) }] }
      },
    } as any)

    const result = await sender.send('offline-gw', job)

    expect(result).toEqual({ ok: false, error: 'target_not_present:offline-gw' })
    expect(calls.map((c) => c.name)).toEqual(['a2a_peer_capabilities'])
  })

  test('fails before dispatch when presence reports cwd admission unavailable', async () => {
    const route = routeTaskboardEvent(statusEvent())
    if (route.action !== 'dispatch') throw new Error('expected dispatch route')
    const job = buildCodexJobRequest(route.dispatch, { cwd: '/project/example-network' })
    const calls: string[] = []
    const sender = new A2ACodexJobSender({
      async callTool(name: string) {
        calls.push(name)
        return toolResponse({
          ok: true,
          can_accept_jobs: false,
          execution_policy: { admission: { ready: false, reason: 'cwd-registration-expired', cwd_source: 'launch-worktree' } },
        })
      },
    } as any)

    expect(await sender.send('not-ready-gw', job)).toEqual({
      ok: false,
      error: 'target_not_ready:not-ready-gw:cwd-registration-expired:launch-worktree',
    })
    expect(calls).toEqual(['a2a_peer_capabilities'])
  })

  test('can skip target presence preflight for durable/offline send experiments', async () => {
    const route = routeTaskboardEvent(statusEvent())
    if (route.action !== 'dispatch') throw new Error('expected dispatch route')
    const job = buildCodexJobRequest(route.dispatch, { cwd: '/project/example-network' })
    const calls: string[] = []
    const sender = new A2ACodexJobSender({
      async callTool(name: string) {
        calls.push(name)
        return { content: [{ type: 'text', text: JSON.stringify({ ok: true, id: 'a2a-msg-1' }) }] }
      },
    } as any, { requirePresence: false })

    const result = await sender.send('maybe-offline-gw', job)

    expect(result).toEqual({ ok: true, id: 'a2a-msg-1', target_agent_id: 'maybe-offline-gw', reply_binding: 'direct' })
    expect(calls).toEqual(['a2a_send'])
  })

  test('launch delivery spawns a worker before sending the task job', async () => {
    await withEnv({
      TASKBOARD_DISPATCH_LAUNCH_WORKTREE: '1',
      TASKBOARD_DISPATCH_LAUNCH_BASE_REF: 'origin/main',
      TASKBOARD_DISPATCH_LAUNCH_ALLOW_WRITE: '1',
      TASKBOARD_DISPATCH_LAUNCH_LABEL_PREFIX: 'taskboard',
    }, async () => {
      const route = routeTaskboardEvent(statusEvent())
      if (route.action !== 'dispatch') throw new Error('expected dispatch route')
      const job = buildCodexJobRequest(route.dispatch, { cwd: '/project/example-network' })
      const calls: Array<{ name: string; args: Record<string, unknown> }> = []
      const sender = new A2ACodexJobSender({
        async callTool(name: string, args: Record<string, unknown>) {
          calls.push({ name, args })
          if (name === 'a2a_peer_capabilities') {
            return toolResponse(args.agent_id === 'codex-gw-sub-task-10481'
              ? readyCapabilities('cwd-task-10481')
              : { ok: true, can_accept_jobs: false })
          }
          if (name === 'a2a_send' && calls.filter((c) => c.name === 'a2a_send').length === 1) {
            return toolResponse({ ok: true, id: 'launch-msg-1' })
          }
          if (name === 'a2a-inbox-messages' && args.action === 'wait') {
            return toolResponse({
              ok: true,
              messages: [{
                id: 'launch-reply-1',
                from: 'codex-gw',
                body: JSON.stringify({
                  schema: 'a2a.launch.result.v1',
                  status: 'launched',
                  job_id: 'launch-tb-10481-12',
                  parent_agent_id: 'codex-gw',
                  agent_id: 'codex-gw-sub-task-10481',
                  cwd: '/workspace/.a2a-worktrees/taskboard-10481',
                  cwd_ref: 'cwd-task-10481',
                }),
              }],
            })
          }
          if (name === 'a2a-inbox-messages' && args.action === 'ack') return toolResponse({ ok: true })
          return toolResponse({ ok: true, id: 'job-msg-1' })
        },
      } as any, {
        delivery: 'launch',
        requirePresence: true,
        replyTo: 'taskboard-dispatcher',
        launchTimeoutMs: 1_000,
        launchPollMs: 25,
      })

      const result = await sender.send('codex-gw', job)

      expect(result).toEqual({
        ok: true,
        id: 'job-msg-1',
        target_agent_id: 'codex-gw-sub-task-10481',
        launch_message_id: 'launch-msg-1',
        launch_job_id: 'launch-tb-10481-12',
        // Review #831 G2-1: the dispatcher sends the job to the launched worker itself.
        reply_binding: 'direct',
      })

      const sendCalls = calls.filter((c) => c.name === 'a2a_send')
      expect(sendCalls).toHaveLength(2)
      expect(sendCalls[0].args.to).toBe('codex-gw')
      const launch = JSON.parse(sendCalls[0].args.body as string)
      expect(launch).toMatchObject({
        schema: 'a2a.launch.request.v1',
        job_id: 'launch-tb-10481-12',
        label: 'taskboard-task-10481',
        reply_to: 'taskboard-dispatcher',
        worktree: '/project/example-network@origin/main',
        policy: {
          allow_write: true,
        },
      })
      expect(launch.policy.write_requesters).toBeUndefined()

      const waitCall = calls.find((c) => c.name === 'a2a-inbox-messages' && c.args.action === 'wait')
      expect(waitCall?.args).toMatchObject({
        action: 'wait',
        type: 'reply',
        corr: 'launch-msg-1',
        schema: 'a2a.launch.result.v1',
        job_id: 'launch-tb-10481-12',
        from: 'codex-gw',
      })

      expect(sendCalls[1].args.to).toBe('codex-gw-sub-task-10481')
      const workerJob = JSON.parse(sendCalls[1].args.body as string)
      expect(workerJob).toMatchObject({
        schema: 'codex.job.request.v1',
        job_id: 'tb-10481-12',
        cwd_ref: 'cwd-task-10481',
      })
      expect(workerJob.cwd).toBeUndefined()
    })
  })

  test('launch delivery uses the canonical remote worktree and forwards only the returned cwd', async () => {
    await withEnv({
      TASKBOARD_DISPATCH_LAUNCH_WORKTREE: '1',
      TASKBOARD_DISPATCH_LAUNCH_ALLOW_WRITE: '1',
    }, async () => {
      const route = routeTaskboardEvent(statusEvent())
      if (route.action !== 'dispatch') throw new Error('expected dispatch route')
      const job = buildCodexJobRequest(route.dispatch, {
        launchWorktree: 'http://forgejo.local/example-team/example-analysis.git@main',
      })
      const sends: any[] = []
      const sender = new A2ACodexJobSender({
        async callTool(name: string, args: Record<string, unknown>) {
          if (name === 'a2a_peer_capabilities') {
            return toolResponse(args.agent_id === 'codex-gw-sub-task-10481'
              ? readyCapabilities('cwd-task-10481')
              : { ok: true, can_accept_jobs: false })
          }
          if (name === 'a2a_send') {
            sends.push(args)
            return toolResponse({ ok: true, id: sends.length === 1 ? 'launch-msg-remote' : 'job-msg-remote' })
          }
          if (name === 'a2a-inbox-messages' && args.action === 'wait') {
            return toolResponse({ ok: true, messages: [{
              id: 'launch-reply-remote',
              from: 'codex-gw',
              body: JSON.stringify({
                schema: 'a2a.launch.result.v1',
                status: 'launched',
                job_id: 'launch-tb-10481-12',
                parent_agent_id: 'codex-gw',
                agent_id: 'codex-gw-sub-task-10481',
                cwd: '/workspace/.a2a-worktrees/ml-task-10880',
                cwd_ref: 'cwd-task-10481',
              }),
            }] })
          }
          return toolResponse({ ok: true })
        },
      } as any, {
        delivery: 'launch',
        requirePresence: true,
        replyTo: 'taskboard-dispatcher',
      })

      const result = await sender.send('codex-gw', job)
      expect(result.ok).toBe(true)
      expect(JSON.parse(sends[0].body)).toMatchObject({
        worktree: 'http://forgejo.local/example-team/example-analysis.git@main',
      })
      const forwarded = JSON.parse(sends[1].body)
      expect(forwarded.cwd_ref).toBe('cwd-task-10481')
      expect(forwarded.cwd).toBeUndefined()
      expect(forwarded.launch_worktree).toBeUndefined()
    })
  })

  test('launch delivery fails closed when the broker reports launch failure', async () => {
    const route = routeTaskboardEvent(statusEvent())
    if (route.action !== 'dispatch') throw new Error('expected dispatch route')
    const job = buildCodexJobRequest(route.dispatch, { cwd: '/project/example-network' })
    const calls: Array<{ name: string; args: Record<string, unknown> }> = []
    const sender = new A2ACodexJobSender({
      async callTool(name: string, args: Record<string, unknown>) {
        calls.push({ name, args })
        if (name === 'a2a_peer_capabilities') return toolResponse({ ok: true, can_accept_jobs: false })
        if (name === 'a2a_send') return toolResponse({ ok: true, id: 'launch-msg-1' })
        if (name === 'a2a-inbox-messages' && args.action === 'wait') {
          return toolResponse({
            ok: true,
            messages: [{
              id: 'launch-reply-1',
              from: 'codex-gw',
              body: JSON.stringify({
                schema: 'a2a.launch.result.v1',
                status: 'failed',
                job_id: 'launch-tb-10481-12',
                parent_agent_id: 'codex-gw',
                error: 'worktree_not_mounted',
              }),
            }],
          })
        }
        return toolResponse({ ok: true })
      },
    } as any, { delivery: 'launch', requirePresence: true, replyTo: 'taskboard-dispatcher' })

    const result = await sender.send('codex-gw', job)

    expect(result).toEqual({
      ok: false,
      error: 'worktree_not_mounted',
      launch_message_id: 'launch-msg-1',
      launch_job_id: 'launch-tb-10481-12',
    })
    expect(calls.filter((c) => c.name === 'a2a_send')).toHaveLength(1)
  })

  test('launch delivery rejects a correlated result from an unexpected sender', async () => {
    const route = routeTaskboardEvent(statusEvent())
    if (route.action !== 'dispatch') throw new Error('expected dispatch route')
    const job = buildCodexJobRequest(route.dispatch, { cwd: '/project/example-network' })
    const calls: Array<{ name: string; args: Record<string, unknown> }> = []
    const sender = new A2ACodexJobSender({
      async callTool(name: string, args: Record<string, unknown>) {
        calls.push({ name, args })
        if (name === 'a2a_peer_capabilities') return toolResponse({ ok: true, can_accept_jobs: false })
        if (name === 'a2a_send') return toolResponse({ ok: true, id: 'launch-msg-spoof' })
        if (name === 'a2a-inbox-messages' && args.action === 'wait') {
          return toolResponse({ ok: true, messages: [{
            id: 'launch-reply-spoof',
            from: 'evil-peer',
            body: JSON.stringify({
              schema: 'a2a.launch.result.v1',
              status: 'launched',
              job_id: 'launch-tb-10481-12',
              parent_agent_id: 'codex-gw',
              agent_id: 'evil-worker',
              cwd: '/workspace/evil-worktree',
            }),
          }] })
        }
        return toolResponse({ ok: true })
      },
    } as any, { delivery: 'launch', requirePresence: true, replyTo: 'taskboard-dispatcher' })

    expect(await sender.send('codex-gw', job)).toEqual({
      ok: false,
      error: 'unexpected_launch_result_sender',
      launch_message_id: 'launch-msg-spoof',
      launch_job_id: 'launch-tb-10481-12',
    })
    expect(calls.find((c) => c.name === 'a2a-inbox-messages' && c.args.action === 'wait')?.args.from).toBe('codex-gw')
    expect(calls.filter((c) => c.name === 'a2a_send')).toHaveLength(1)
  })

  test('launch delivery rejects a worker identity not issued by the expected broker', async () => {
    const route = routeTaskboardEvent(statusEvent())
    if (route.action !== 'dispatch') throw new Error('expected dispatch route')
    const job = buildCodexJobRequest(route.dispatch, { cwd: '/project/example-network' })
    let sends = 0
    const sender = new A2ACodexJobSender({
      async callTool(name: string, args: Record<string, unknown>) {
        if (name === 'a2a_peer_capabilities') return toolResponse({ ok: true, can_accept_jobs: true })
        if (name === 'a2a_send') {
          sends++
          return toolResponse({ ok: true, id: 'launch-msg-parent' })
        }
        if (name === 'a2a-inbox-messages' && args.action === 'wait') {
          return toolResponse({ ok: true, messages: [{
            id: 'launch-reply-parent',
            from: 'codex-gw',
            body: JSON.stringify({
              schema: 'a2a.launch.result.v1',
              status: 'launched',
              job_id: 'launch-tb-10481-12',
              parent_agent_id: 'unrelated-broker',
              agent_id: 'unrelated-worker',
              cwd: '/workspace/unrelated-worker',
            }),
          }] })
        }
        return toolResponse({ ok: true })
      },
    } as any, { delivery: 'launch', requirePresence: true, replyTo: 'taskboard-dispatcher' })

    expect(await sender.send('codex-gw', job)).toEqual({
      ok: false,
      error: 'unexpected_launch_result_parent',
      launch_message_id: 'launch-msg-parent',
      launch_job_id: 'launch-tb-10481-12',
    })
    expect(sends).toBe(1)
  })

  for (const [label, cwd] of [
    ['relative', 'relative/path'],
    ['traversal escape', '/workspace/../../etc'],
    ['dot alias', '/workspace/./worker'],
    ['duplicate separator alias', '/workspace//worker'],
    ['backslash traversal alias', '/workspace\\..\\etc'],
    ['control character', '/workspace/worker\u0000suffix'],
    ['oversized', `/${'a'.repeat(769)}`],
  ] as const) {
    test(`launch delivery rejects lexically invalid returned cwd (${label})`, async () => {
      const route = routeTaskboardEvent(statusEvent())
      if (route.action !== 'dispatch') throw new Error('expected dispatch route')
      const job = buildCodexJobRequest(route.dispatch, { cwd: '/project/example-network' })
      let sends = 0
      const sender = new A2ACodexJobSender({
        async callTool(name: string, args: Record<string, unknown>) {
          if (name === 'a2a_peer_capabilities') return toolResponse({ ok: true, can_accept_jobs: true })
          if (name === 'a2a_send') {
            sends++
            return toolResponse({ ok: true, id: 'launch-msg-cwd' })
          }
          if (name === 'a2a-inbox-messages' && args.action === 'wait') {
            return toolResponse({ ok: true, messages: [{
              id: 'launch-reply-cwd',
              from: 'codex-gw',
              body: JSON.stringify({
                schema: 'a2a.launch.result.v1',
                status: 'launched',
                job_id: 'launch-tb-10481-12',
                parent_agent_id: 'codex-gw',
                agent_id: 'launched-worker',
                cwd,
              }),
            }] })
          }
          return toolResponse({ ok: true })
        },
      } as any, { delivery: 'launch', requirePresence: true, replyTo: 'taskboard-dispatcher' })

      expect(await sender.send('codex-gw', job)).toEqual({
        ok: false,
        error: 'launch_result_invalid_cwd',
        launch_message_id: 'launch-msg-cwd',
        launch_job_id: 'launch-tb-10481-12',
      })
      expect(sends).toBe(1)
    })
  }

  test('launch delivery rejects mismatched cwd aliases in one broker result', async () => {
    const route = routeTaskboardEvent(statusEvent())
    if (route.action !== 'dispatch') throw new Error('expected dispatch route')
    const job = buildCodexJobRequest(route.dispatch, { cwd: '/project/example-network' })
    let sends = 0
    const sender = new A2ACodexJobSender({
      async callTool(name: string, args: Record<string, unknown>) {
        if (name === 'a2a_peer_capabilities') return toolResponse({ ok: true, can_accept_jobs: true })
        if (name === 'a2a_send') {
          sends++
          return toolResponse({ ok: true, id: 'launch-msg-cwd-mismatch' })
        }
        if (name === 'a2a-inbox-messages' && args.action === 'wait') {
          return toolResponse({ ok: true, messages: [{
            id: 'launch-reply-cwd-mismatch',
            from: 'codex-gw',
            body: JSON.stringify({
              schema: 'a2a.launch.result.v1',
              status: 'launched',
              job_id: 'launch-tb-10481-12',
              parent_agent_id: 'codex-gw',
              agent_id: 'launched-worker',
              cwd: '/workspace/worker-one',
              worktree_path: '/workspace/worker-two',
            }),
          }] })
        }
        return toolResponse({ ok: true })
      },
    } as any, { delivery: 'launch', requirePresence: true, replyTo: 'taskboard-dispatcher' })

    expect(await sender.send('codex-gw', job)).toMatchObject({ ok: false, error: 'launch_result_invalid_cwd' })
    expect(sends).toBe(1)
  })

  test('launch delivery rejects conflicting broker replies', async () => {
    const route = routeTaskboardEvent(statusEvent())
    if (route.action !== 'dispatch') throw new Error('expected dispatch route')
    const job = buildCodexJobRequest(route.dispatch, { cwd: '/project/example-network' })
    let sends = 0
    const sender = new A2ACodexJobSender({
      async callTool(name: string, args: Record<string, unknown>) {
        if (name === 'a2a_peer_capabilities') return toolResponse({ ok: true, can_accept_jobs: false })
        if (name === 'a2a_send') {
          sends++
          return toolResponse({ ok: true, id: 'launch-msg-conflict' })
        }
        if (name === 'a2a-inbox-messages' && args.action === 'wait') {
          const result = (agent_id: string, cwd: string, id: string) => ({
            id,
            from: 'codex-gw',
            body: JSON.stringify({
              schema: 'a2a.launch.result.v1', status: 'launched', job_id: 'launch-tb-10481-12',
              parent_agent_id: 'codex-gw', agent_id, cwd,
            }),
          })
          return toolResponse({ ok: true, messages: [
            result('worker-one', '/workspace/one', 'launch-reply-one'),
            result('worker-two', '/workspace/two', 'launch-reply-two'),
          ] })
        }
        return toolResponse({ ok: true })
      },
    } as any, { delivery: 'launch', requirePresence: true, replyTo: 'taskboard-dispatcher' })

    expect(await sender.send('codex-gw', job)).toEqual({
      ok: false,
      error: 'conflicting_launch_results',
      launch_message_id: 'launch-msg-conflict',
      launch_job_id: 'launch-tb-10481-12',
    })
    expect(sends).toBe(1)
  })

  for (const [capacityLabel, workerCapacity, shouldSend] of [
    ['missing', undefined, false],
    ['false', false, false],
    ['true', true, true],
  ] as const) {
    test(`launch delivery requires launched-worker can_accept_jobs=true (${capacityLabel})`, async () => {
      const route = routeTaskboardEvent(statusEvent())
      if (route.action !== 'dispatch') throw new Error('expected dispatch route')
      const job = buildCodexJobRequest(route.dispatch, { cwd: '/project/example-network' })
      let sends = 0
      const sender = new A2ACodexJobSender({
        async callTool(name: string, args: Record<string, unknown>) {
          if (name === 'a2a_peer_capabilities') {
            if (args.agent_id === 'codex-gw') return toolResponse({ ok: true, can_accept_jobs: false })
            return toolResponse({
              ...(workerCapacity === undefined ? { ok: true } : readyCapabilities('cwd-launched-worker', workerCapacity)),
            })
          }
          if (name === 'a2a_send') {
            sends++
            return toolResponse({ ok: true, id: sends === 1 ? 'launch-msg-capacity' : 'job-msg-capacity' })
          }
          if (name === 'a2a-inbox-messages' && args.action === 'wait') {
            return toolResponse({ ok: true, messages: [{
              id: 'launch-reply-capacity',
              from: 'codex-gw',
              body: JSON.stringify({
                schema: 'a2a.launch.result.v1',
                status: 'launched',
                job_id: 'launch-tb-10481-12',
                parent_agent_id: 'codex-gw',
                agent_id: 'launched-worker',
                cwd: '/workspace/launched-worktree',
                cwd_ref: 'cwd-launched-worker',
              }),
            }] })
          }
          return toolResponse({ ok: true })
        },
      } as any, {
        delivery: 'launch',
        requirePresence: capacityLabel === 'missing' ? false : true,
        replyTo: 'taskboard-dispatcher',
      })

      const result = await sender.send('codex-gw', job)
      if (shouldSend) {
        expect(result).toMatchObject({ ok: true, target_agent_id: 'launched-worker' })
        expect(sends).toBe(2)
      } else {
        expect(result).toMatchObject({
          ok: false,
          error: capacityLabel === 'false'
            ? 'target_not_ready:launched-worker:lifecycle-unavailable:launch-worktree'
            : 'target_not_ready:launched-worker:unavailable:none',
        })
        expect(sends).toBe(1)
      }
    })
  }

  test('commitless review requests keep supported direct reviewer dispatch', async () => {
    await withEnv({
      TASKBOARD_DISPATCH_REVIEW_AGENT_ID_CODE_REVIEWER: 'code-reviewer',
      TASKBOARD_DISPATCH_LAUNCH_REVIEW_REQUESTS: undefined,
    }, async () => {
      const base = reviewRequestEvent()
      const direct = reviewRequestEvent({ payload: { ...(base.payload as any), review_request: { ...(base.payload as any).review_request, commit_sha: null, commitless: true } } })
      const route = routeTaskboardEvent(direct, { defaultAgentId: 'codex-gw' })
      if (route.action !== 'dispatch') throw new Error('expected dispatch route')
      const job = buildCodexJobRequest(route.dispatch, { cwd: '/project/example-network' })
      const calls: Array<{ name: string; args: Record<string, unknown> }> = []
      const sender = new A2ACodexJobSender({
        async callTool(name: string, args: Record<string, unknown>) {
          calls.push({ name, args })
          if (name === 'a2a_peer_capabilities') return toolResponse(readyCapabilities('cwd-code-reviewer'))
          if (name === 'a2a_peer_detail') return toolResponse({ ok: true, peers: [{
            id: 'code-reviewer',
            profile: { role: 'code-reviewer', profile_id: 'code-reviewer', revision: 'abcdef123456', source: 'roles/code-reviewer', soul_bytes: 2048 },
          }] })
          return toolResponse({ ok: true, id: 'review-msg-1' })
        },
      } as any, { delivery: 'launch', requirePresence: true })

      const result = await sender.send(route.dispatch.target_agent_id, job)

      expect(result).toEqual({ ok: true, id: 'review-msg-1', target_agent_id: 'code-reviewer', reply_binding: 'direct' })
      expect(calls.map((c) => c.name)).toEqual(['a2a_peer_capabilities', 'a2a_peer_detail', 'a2a_send'])
      const sentJob = JSON.parse(calls[2].args.body as string)
      expect(sentJob).toMatchObject({
        schema: 'codex.job.request.v1',
        job_id: 'tb-review-10481-901',
        cwd_ref: 'cwd-code-reviewer',
      })
      expect(sentJob.cwd).toBeUndefined()
    })
  })

  test('fails closed when managed QA presence lacks canonical profile revision proof', async () => {
    await withEnv({ TASKBOARD_DISPATCH_REVIEW_AGENT_ID_QA: 'agent-qa' }, async () => {
      const base = reviewRequestEvent()
      const event = reviewRequestEvent({ payload: {
        ...(base.payload as any),
        role_key: 'qa',
        review_request: { ...(base.payload as any).review_request, role_key: 'qa', commit_sha: null, commitless: true },
      } })
      const route = routeTaskboardEvent(event)
      if (route.action !== 'dispatch') throw new Error('expected dispatch')
      const job = buildCodexJobRequest(route.dispatch, { cwd: '/project/repo' })
      const calls: string[] = []
      const sender = new A2ACodexJobSender({ async callTool(name: string) {
        calls.push(name)
        if (name === 'a2a_peer_capabilities') return toolResponse(readyCapabilities('cwd-agent-qa'))
        if (name === 'a2a_peer_detail') return toolResponse({ ok: true, peers: [{
          id: 'agent-qa', profile: { role: 'qa', profile_id: 'qa', source: 'roles/qa', soul_bytes: 2048 },
        }] })
        throw new Error('must not send')
      } } as any)
      expect(await sender.send('agent-qa', job)).toEqual({ ok: false, error: 'reviewer_profile_mismatch:qa' })
      expect(calls).toEqual(['a2a_peer_capabilities', 'a2a_peer_detail'])
    })
  })

  test('builds launch requests with the task cwd as a worktree source', async () => {
    await withEnv({
      TASKBOARD_DISPATCH_LAUNCH_WORKTREE: '1',
      TASKBOARD_DISPATCH_LAUNCH_BASE_REF: 'origin/main',
      TASKBOARD_DISPATCH_LAUNCH_ALLOW_WRITE: undefined,
      TASKBOARD_DISPATCH_LAUNCH_CLEANUP_POLICY: undefined,
    }, async () => {
      const route = routeTaskboardEvent(statusEvent())
      if (route.action !== 'dispatch') throw new Error('expected dispatch route')
      const job = buildCodexJobRequest(route.dispatch, { cwd: '/project/example-network' })

      expect(buildTaskboardLaunchRequest(job, { replyTo: 'taskboard-dispatcher' })).toMatchObject({
        schema: 'a2a.launch.request.v1',
        job_id: 'launch-tb-10481-12',
        label: 'taskboard-task-10481',
        worktree: '/project/example-network@origin/main',
        reply_to: 'taskboard-dispatcher',
        cleanup_policy: 'remove-after-job',
        policy: {
          allow_write: true,
        },
      })
    })
  })

  test('carries the dispatcher-scoped model as policy.model (acceptance 10)', async () => {
    // the dispatcher keeps qwen EXPLICITLY through TASKBOARD_DISPATCH_MODEL instead of
    // a global routing default. When it is unset the launch names no model and resolves to the Codex
    // default, so this key must be absent rather than filled with a fallback.
    await withEnv({
      TASKBOARD_DISPATCH_LAUNCH_WORKTREE: '1',
      TASKBOARD_DISPATCH_LAUNCH_BASE_REF: 'origin/main',
      TASKBOARD_DISPATCH_MODEL: 'qwen3.8-27b',
    }, async () => {
      const route = routeTaskboardEvent(statusEvent())
      if (route.action !== 'dispatch') throw new Error('expected dispatch route')
      const job = buildCodexJobRequest(route.dispatch, { cwd: '/project/example-network' })
      const launch = buildTaskboardLaunchRequest(job, { replyTo: 'taskboard-dispatcher' })
      expect(launch.policy.model).toBe('qwen3.8-27b')
      // The model is the ONLY routing input the dispatcher adds: no sandbox/endpoint rewrite.
      expect(launch.policy.sandbox).toBe('danger-full-access')
    })

    await withEnv({ TASKBOARD_DISPATCH_MODEL: undefined }, async () => {
      const route = routeTaskboardEvent(statusEvent())
      if (route.action !== 'dispatch') throw new Error('expected dispatch route')
      const job = buildCodexJobRequest(route.dispatch, { cwd: '/project/example-network' })
      expect('model' in buildTaskboardLaunchRequest(job, { replyTo: 'taskboard-dispatcher' }).policy).toBe(false)
    })
  })
})

describe('taskboard dispatcher idempotency', () => {
  test('does not ACK an unconfigured review target', async () => {
    await withEnv({
      TASKBOARD_DISPATCH_REVIEW_AGENT_ID: undefined,
      TASKBOARD_DISPATCH_REVIEW_AGENT_ID_CODE_REVIEWER: undefined,
    }, async () => {
      const dispatcher = new TaskboardEventDispatcher({
        sendJob: () => ({ ok: true }),
      })
      expect(await dispatcher.handle(reviewRequestEvent())).toEqual({
        action: 'dispatch_failed',
        ack: false,
        event_id: 'tb-review-10481-901',
        task_id: 10481,
        target_agent_id: 'unconfigured-code-reviewer',
        job_id: 'tb-review-10481-901',
        error: 'review_target_unconfigured',
      })
    })
  })

  test('duplicate event is an idempotent no-op and does not send twice', async () => {
    const sent: any[] = []
    const dispatcher = new TaskboardEventDispatcher({
      cwd: '/home/dev/git',
      hooks: new InMemoryTaskboardAgentRunStore(() => 'run-1'),
      sendJob: (input) => {
        sent.push(input)
        return { ok: true }
      },
    })

    const first = await dispatcher.handle(statusEvent())
    const second = await dispatcher.handle(statusEvent())

    expect(first.action).toBe('dispatched')
    expect(second).toMatchObject({
      action: 'duplicate',
      ack: true,
      reason: 'duplicate',
      event_id: 'tb-evt-10481-12',
      task_id: 10481,
      agent_run_id: 'run-1',
    })
    expect(sent).toHaveLength(1)
  })

  test('In Progress no-ops report a distinct reason and comment once without enqueueing', async () => {
    const event = statusEvent({ payload: { from_status: ' In Progress ', to_status: 'in progress' } })
    const comments: string[] = []
    const idempotency = new MemoryIdempotencyStore()
    const deps = {
      sender: { async send() { throw new Error('a no-op must not send') } },
      runs: {
        async createOrReuse() { throw new Error('a no-op must not claim a run') },
        async update() { throw new Error('a no-op must not update a run') },
        async postComment(_taskId: number, _agent: string, content: string) { comments.push(content) },
      },
      oneshot: { async submit() { throw new Error('a no-op must not enqueue') } },
      idempotency,
    }
    expect(routeTaskboardEvent(event)).toMatchObject({ action: 'observe', reason: 'already_in_progress' })
    expect(await processTaskboardEvent(event, deps)).toMatchObject({ action: 'ignored', reason: 'already_in_progress' })
    expect(comments).toEqual(['Ticket already in progress; move to Backlog then In Progress to re-dispatch.'])
    expect(await processTaskboardEvent(event, deps)).toMatchObject({ action: 'ignored', reason: 'duplicate' })
    expect(comments).toHaveLength(1)
  })

  test('a failed no-op comment leaves the event retryable', async () => {
    const event = statusEvent({ payload: { from_status: 'In Progress', to_status: 'In Progress' } })
    const idempotency = new MemoryIdempotencyStore()
    let down = true
    const comments: string[] = []
    const deps = {
      sender: { async send() { throw new Error('a no-op must not send') } },
      runs: {
        async createOrReuse() { throw new Error('a no-op must not claim') },
        async update() {},
        async postComment(_taskId: number, _agent: string, content: string) {
          if (down) throw new Error('comment unavailable')
          comments.push(content)
        },
      },
      idempotency,
    }
    await expect(processTaskboardEvent(event, deps)).rejects.toThrow('comment unavailable')
    down = false
    expect(await processTaskboardEvent(event, deps)).toMatchObject({ reason: 'already_in_progress' })
    expect(comments).toHaveLength(1)
  })

  test('non-In-Progress status changes are observed and never dispatched', async () => {
    const event = statusEvent({
      event_id: 'tb-evt-10481-13',
      idempotency: { task_id: 10481, fire_generation: 13, event_id: 'tb-evt-10481-13' },
      payload: {
        from_status: 'In Progress',
        to_status: 'Done',
        task: { id: 10481, status: 'Done', agent_id: 'codex-gw-pm' },
      },
    })
    let prepareCalls = 0
    let sendCalls = 0
    const dispatcher = new TaskboardEventDispatcher({
      hooks: {
        prepareAgentRun: () => {
          prepareCalls++
          return { action: 'dispatch' }
        },
      },
      sendJob: () => {
        sendCalls++
        return { ok: true }
      },
    })

    const result = await dispatcher.handle(event)
    expect(result).toMatchObject({
      action: 'observed',
      ack: true,
      reason: 'status_not_in_progress',
      event_id: 'tb-evt-10481-13',
    })
    expect(prepareCalls).toBe(0)
    expect(sendCalls).toBe(0)
  })
})

describe('taskboard dispatcher codex reply handling', () => {
  const attrs = { feed: 'a2a', kind: 'direct', type: 'reply', corr: 'a2a-msg-1', from: 'codex-gw-pm', to: 'taskboard-dispatcher', thread: 'taskboard:task:10481:review:code-reviewer:901' }

  test('classifies codex completed/failed/rejected replies and ignores unrelated traffic', () => {
    expect(classifyCodexJobReply(JSON.stringify({ schema: 'codex.job.completed.v1', job_id: 'tb-10481-12', status: 'completed', output: 'done' }), attrs))
      .toMatchObject({ kind: 'completed', job_id: 'tb-10481-12', corr: 'a2a-msg-1', output: 'done' })
    expect(classifyCodexJobReply(JSON.stringify({ schema: 'codex.job.failed.v1', job_id: 'tb-10481-12', error: 'turn_timeout' }), attrs))
      .toMatchObject({ kind: 'failed', error: 'turn_timeout' })
    expect(classifyCodexJobReply(JSON.stringify({ schema: 'codex.job.rejected.v1', job_id: 'tb-10481-12', reason: 'budget-shed' }), attrs))
      .toMatchObject({ kind: 'rejected', reason: 'budget-shed' })
    expect(classifyCodexJobReply('not-json', attrs)).toMatchObject({ kind: 'ignore', reason: 'bad_json' })
    expect(classifyCodexJobReply(JSON.stringify({ schema: 'codex.job.completed.v1', job_id: 'tb-10481-12' }), { ...attrs, type: 'msg' }))
      .toMatchObject({ kind: 'ignore', reason: 'not_a2a_reply' })
  })

  test('completed reply transitions run through running to succeeded and posts a task comment', async () => {
    const updates: any[] = []
    const comments: any[] = []
    const handler = new TaskboardReplyHandler({
      runs: {
        async createOrReuse() { return null },
        async update(runId, update) { updates.push({ runId, update }) },
        async postComment(taskId, agent, content) { comments.push({ taskId, agent, content }) },
      },
    })
    handler.track({ corr: 'a2a-msg-1', job_id: 'tb-10481-12', event_id: 'tb-evt-10481-12', task_id: 10481, agent_run_id: 55, target: 'codex-gw-pm' })

    const result = await handler.handleInbound(
      JSON.stringify({ schema: 'codex.job.completed.v1', job_id: 'tb-10481-12', status: 'completed', output: 'model review complete' }),
      attrs,
    )

    expect(result).toMatchObject({ action: 'updated', run_id: 55, reply: { kind: 'completed' } })
    expect(updates).toEqual([
      { runId: 55, update: { status: 'running', session_id: 'tb-10481-12' } },
      { runId: 55, update: { status: 'succeeded' } },
    ])
    expect(comments).toHaveLength(1)
    expect(comments[0]).toMatchObject({ taskId: 10481, agent: 'taskboard-dispatcher' })
    expect(comments[0].content).toContain('model review complete')
  })

  test('completed review reply submits a structured V2 review verdict', async () => {
    const updates: any[] = []
    const comments: any[] = []
    const submissions: any[] = []
    const handler = new TaskboardReplyHandler({
      runs: {
        async createOrReuse() { return null },
        async update(runId, update) { updates.push({ runId, update }) },
        async postComment(taskId, agent, content) { comments.push({ taskId, agent, content }) },
        async submitReview(reviewRequestId, roleKey, submission) {
          submissions.push({ reviewRequestId, roleKey, submission })
          return { action: 'submitted', verdict: submission.verdict, review_id: 777 }
        },
      },
    })
    handler.track({
      corr: 'a2a-msg-1',
      job_id: 'tb-review-10481-901',
      thread_key: 'taskboard:task:10481:review:code-reviewer:901',
      event_id: 'tb-review-10481-901',
      task_id: 10481,
      agent_run_id: 56,
      target: 'codex-gw-pm',
      review_request_id: 901,
      review_role_key: 'code-reviewer',
      review_commit_sha: 'bed858bb86385d3dd22e73aa4d5c5c0f2b7d0297',
    })

    const output = [
      'No blocking findings.',
      '',
      '```json',
      JSON.stringify({
        taskboard_review_result: {
          verdict: 'APPROVE',
          findings_md: 'No blocking findings.',
          findings: [{ severity: 'info', message: 'Reviewed focused diff.' }],
        },
      }, null, 2),
      '```',
    ].join('\n')
    await handler.handleInbound(
      JSON.stringify({ schema: 'codex.job.completed.v1', job_id: 'tb-review-10481-901', status: 'completed', output }),
      attrs,
    )

    expect(submissions).toEqual([
      {
        reviewRequestId: 901,
        roleKey: 'code-reviewer',
        submission: {
          verdict: 'APPROVE',
          commit_sha: 'bed858bb86385d3dd22e73aa4d5c5c0f2b7d0297',
          findings_md: 'Reviewer: codex-gw-pm\nJob: tb-review-10481-901\nReviewed head: bed858bb86385d3dd22e73aa4d5c5c0f2b7d0297\n\nNo blocking findings.',
          findings: [{ severity: 'info', message: 'Reviewed focused diff.' }],
        },
      },
    ])
    expect(updates).toEqual([
      { runId: 56, update: { status: 'running', session_id: 'tb-review-10481-901' } },
      { runId: 56, update: { status: 'succeeded' } },
    ])
    expect(comments[0].content).toContain('Review verdict writeback:')
    expect(comments[0].content).toContain('Status: submitted APPROVE')
    expect(comments[0].content).toContain('Review ID: 777')
  })

  test('completed review reply accepts top-level taskboard_review_result with text-array output', async () => {
    const comments: any[] = []
    const submissions: any[] = []
    const handler = new TaskboardReplyHandler({
      runs: {
        async createOrReuse() { return null },
        async update() {},
        async postComment(taskId, agent, content) { comments.push({ taskId, agent, content }) },
        async submitReview(reviewRequestId, roleKey, submission) {
          submissions.push({ reviewRequestId, roleKey, submission })
          return { action: 'submitted', verdict: submission.verdict, review_id: 780 }
        },
      },
    })
    handler.track({
      corr: 'a2a-msg-1',
      job_id: 'tb-review-10481-904',
      thread_key: 'taskboard:task:10481:review:security-auditor:904',
      event_id: 'tb-review-10481-904',
      task_id: 10481,
      agent_run_id: 59,
      target: 'codex-gw-pm',
      review_request_id: 904,
      review_role_key: 'security-auditor',
      review_commit_sha: 'bed858bb86385d3dd22e73aa4d5c5c0f2b7d0297',
    })

    await handler.handleInbound(
      JSON.stringify({
        schema: 'codex.job.completed.v1',
        job_id: 'tb-review-10481-904',
        status: 'completed',
        output: [{ type: 'text', text: 'Status: APPROVE security review.' }],
        taskboard_review_result: {
          verdict: 'APPROVE',
          commit_sha: 'bed858bb86385d3dd22e73aa4d5c5c0f2b7d0297',
          findings_md: 'Security review approved.',
          findings: [{ severity: 'info', message: 'Reviewed security surface.' }],
        },
      }),
      { ...attrs, thread: 'taskboard:task:10481:review:security-auditor:904' },
    )

    expect(submissions).toEqual([
      {
        reviewRequestId: 904,
        roleKey: 'security-auditor',
        submission: {
          verdict: 'APPROVE',
          commit_sha: 'bed858bb86385d3dd22e73aa4d5c5c0f2b7d0297',
          findings_md: 'Reviewer: codex-gw-pm\nJob: tb-review-10481-904\nReviewed head: bed858bb86385d3dd22e73aa4d5c5c0f2b7d0297\n\nSecurity review approved.',
          findings: [{ severity: 'info', message: 'Reviewed security surface.' }],
        },
      },
    ])
    expect(comments[0].content).toContain('Status: APPROVE security review.')
    expect(comments[0].content).toContain('Status: submitted APPROVE')
    expect(comments[0].content).toContain('Review ID: 780')
  })

  test('completed review reply submits a commit-less verdict (Chore / no-PR) instead of skipping', async () => {
    // #10557 / #10556: when no commit is available from the reply, the pending record, or the API,
    // the verdict for a commit-less task must still be submitted (not silently skipped).
    const comments: any[] = []
    const submissions: any[] = []
    const handler = new TaskboardReplyHandler({
      runs: {
        async createOrReuse() { return null },
        async update() {},
        async postComment(taskId, agent, content) { comments.push({ taskId, agent, content }) },
        async submitReview(reviewRequestId, roleKey, submission) {
          submissions.push({ reviewRequestId, roleKey, submission })
          return { action: 'submitted', verdict: submission.verdict, review_id: 778 }
        },
        // No getTaskCommitSha and no review_commit_sha => genuinely commit-less.
      },
    })
    handler.track({
      corr: 'a2a-msg-1',
      job_id: 'tb-review-10481-902',
      thread_key: 'taskboard:task:10481:review:code-reviewer:902',
      event_id: 'tb-review-10481-902',
      task_id: 10481,
      agent_run_id: 57,
      target: 'codex-gw-pm',
      review_request_id: 902,
      review_role_key: 'code-reviewer',
      review_commitless: true,
    })

    const output = [
      '```json',
      JSON.stringify({ taskboard_review_result: { verdict: 'APPROVE', findings_md: 'Chore verified; no code artifact to diff.' } }),
      '```',
    ].join('\n')
    await handler.handleInbound(
      JSON.stringify({ schema: 'codex.job.completed.v1', job_id: 'tb-review-10481-902', status: 'completed', output }),
      { ...attrs, thread: 'taskboard:task:10481:review:code-reviewer:902' },
    )

    expect(submissions).toEqual([
      {
        reviewRequestId: 902,
        roleKey: 'code-reviewer',
        submission: { verdict: 'APPROVE', findings_md: 'Reviewer: codex-gw-pm\nJob: tb-review-10481-902\nReviewed head: (commitless)\n\nChore verified; no code artifact to diff.', findings: [] },
      },
    ])
    expect(submissions[0].submission.commit_sha).toBeUndefined()
    expect(comments[0].content).toContain('Status: submitted APPROVE')
    expect(comments[0].content).not.toContain('missing commit_sha')
  })

  test('completed review reply never substitutes the task current head for an unbound request', async () => {
    const submissions: any[] = []
    let fetchCalls = 0
    const handler = new TaskboardReplyHandler({
      runs: {
        async createOrReuse() { return null },
        async update() {},
        async postComment() {},
        async getTaskCommitSha() { fetchCalls++; return 'newer-task-head' },
        async submitReview(reviewRequestId, roleKey, submission) {
          submissions.push({ reviewRequestId, roleKey, submission })
          return { action: 'submitted', verdict: submission.verdict, review_id: 779 }
        },
      },
    })
    handler.track({
      corr: 'a2a-msg-1',
      job_id: 'tb-review-10481-903',
      thread_key: 'taskboard:task:10481:review:code-reviewer:903',
      event_id: 'tb-review-10481-903',
      task_id: 10481,
      agent_run_id: 58,
      target: 'codex-gw-pm',
      review_request_id: 903,
      review_role_key: 'code-reviewer',
    })
    const output = ['```json', JSON.stringify({ taskboard_review_result: { verdict: 'APPROVE', findings_md: 'LGTM.' } }), '```'].join('\n')
    await handler.handleInbound(
      JSON.stringify({ schema: 'codex.job.completed.v1', job_id: 'tb-review-10481-903', status: 'completed', output }),
      { ...attrs, thread: 'taskboard:task:10481:review:code-reviewer:903' },
    )
    expect(fetchCalls).toBe(0)
    expect(submissions).toEqual([])
  })

  test('completed review reply without structured JSON is safely skipped', async () => {
    const comments: any[] = []
    let submitCalls = 0
    const handler = new TaskboardReplyHandler({
      runs: {
        async createOrReuse() { return null },
        async update() {},
        async postComment(taskId, agent, content) { comments.push({ taskId, agent, content }) },
        async submitReview() {
          submitCalls++
          return { action: 'submitted', verdict: 'COMMENT' }
        },
      },
    })
    handler.track({
      corr: 'a2a-msg-1',
      job_id: 'tb-review-10481-901',
      thread_key: 'taskboard:task:10481:review:code-reviewer:901',
      event_id: 'tb-review-10481-901',
      task_id: 10481,
      agent_run_id: 56,
      target: 'codex-gw-pm',
      review_request_id: 901,
      review_role_key: 'code-reviewer',
      review_commit_sha: 'bed858bb86385d3dd22e73aa4d5c5c0f2b7d0297',
    })

    await handler.handleInbound(
      JSON.stringify({ schema: 'codex.job.completed.v1', job_id: 'tb-review-10481-901', status: 'completed', output: 'Looks fine, but no machine block.' }),
      attrs,
    )

    expect(submitCalls).toBe(0)
    expect(comments[0].content).toContain('Status: skipped')
    expect(comments[0].content).toContain('missing taskboard_review_result JSON block')
  })

  test('extracts review verdicts from fenced JSON blocks', () => {
    const result = extractTaskboardReviewResult([
      'summary',
      '```json',
      '{"taskboard_review_result":{"verdict":"changes requested","commit_sha":"abc123","findings_md":"Fix it","findings":[{"severity":"high"}]}}',
      '```',
    ].join('\n'))

    expect(result).toEqual({
      verdict: 'REQUEST_CHANGES',
      commit_sha: 'abc123',
      findings_md: 'Fix it',
      findings: [{ severity: 'high' }],
    })
  })

  test('rejected reply marks the run endpoint_failed with failure detail', async () => {
    const updates: any[] = []
    const comments: any[] = []
    const handler = new TaskboardReplyHandler({
      runs: {
        async createOrReuse() { return null },
        async update(runId, update) { updates.push({ runId, update }) },
        async postComment(taskId, agent, content) { comments.push({ taskId, agent, content }) },
      },
    })
    handler.track({ corr: 'a2a-msg-1', job_id: 'tb-10481-12', event_id: 'tb-evt-10481-12', task_id: 10481, agent_run_id: 55, target: 'codex-gw-pm' })

    await handler.handleInbound(
      JSON.stringify({ schema: 'codex.job.rejected.v1', job_id: 'tb-10481-12', reason: 'write-unauthorized', detail: 'approval-policy-not-never' }),
      attrs,
    )

    expect(updates).toEqual([
      { runId: 55, update: { status: 'endpoint_failed', failure_class: 'endpoint_invalid_response', failure_detail: 'write-unauthorized: approval-policy-not-never' } },
    ])
    expect(comments[0].content).toContain('Rejected: write-unauthorized')
  })

  test('completion comments include claim-check result references when output was previewed', () => {
    const comment = buildCodexReplyComment(
      { kind: 'completed', job_id: 'tb-10481-12', status: 'completed', output: 'preview', result_ref: 'alloyium:a2a:blob:x', output_preview: true, msg: {} },
      { job_id: 'tb-10481-12', event_id: 'tb-evt-10481-12', task_id: 10481, agent_run_id: 55, target: 'codex-gw-pm' },
    )
    expect(comment).toContain('Result ref: alloyium:a2a:blob:x')
    expect(comment).toContain('claim-checked')
  })
})

describe('release-h review request binding and sanitization', () => {
  const boundAttrs = {
    feed: 'a2a', kind: 'direct', type: 'reply', corr: 'bound-corr',
    from: 'agent-code-reviewer', to: 'taskboard-dispatcher',
    thread: 'taskboard:task:10481:review:code-reviewer:901',
  }

  function boundPending() {
    return {
      corr: 'bound-corr',
      job_id: 'tb-review-10481-901',
      thread_key: 'taskboard:task:10481:review:code-reviewer:901',
      event_id: 'tb-review-10481-901',
      task_id: 10481,
      agent_run_id: 91,
      target: 'agent-code-reviewer',
      review_request_id: 901,
      review_role_key: 'code-reviewer',
      review_commit_sha: 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa',
      dispatch_admitted: true,
    }
  }

  test('gateway replies can omit thread only with admitted binding and matching publication', async () => {
    for (const [admitted,corr,expected] of [[true,'bound-corr',true],[false,'bound-corr',false],[true,undefined,false]] as const) {
      const submissions:any[]=[]
      const handler=new TaskboardReplyHandler({runs:{async createOrReuse(){return null},async update(){},async submitReview(_id,_role,submission){submissions.push(submission);return {action:'submitted',verdict:submission.verdict}}}})
      handler.track({...boundPending(),dispatch_admitted:admitted,reply_binding:'direct'})
      const result=await handler.handleInbound(JSON.stringify({schema:'codex.job.completed.v1',job_id:'tb-review-10481-901',status:'completed',output:JSON.stringify({taskboard_review_result:{verdict:'APPROVE'}})}),{...boundAttrs,thread:undefined,corr})
      expect(result.action).toBe(expected?'updated':'ignored')
      expect(submissions).toHaveLength(expected?1:0)
    }
  })

  test('rejects terminal replies unless sender, job, task, request and role remain request-bound', async () => {
    const submissions: unknown[] = []
    const updates: unknown[] = []
    const handler = new TaskboardReplyHandler({ runs: {
      async createOrReuse() { return null },
      async update(runId, update) { updates.push({ runId, update }) },
      async submitReview(requestId, role, submission) { submissions.push({ requestId, role, submission }); return { action: 'submitted', verdict: submission.verdict } },
    } })
    handler.track(boundPending())
    const content = JSON.stringify({
      schema: 'codex.job.completed.v1', job_id: 'tb-review-10481-901', status: 'completed',
      output: JSON.stringify({ taskboard_review_result: { verdict: 'APPROVE' } }),
    })
    for (const attrs of [
      { ...boundAttrs, from: 'attacker' },
    ]) expect(await handler.handleInbound(content, attrs)).toMatchObject({ action: 'ignored' })
    const wrongJob = content.replaceAll('tb-review-10481-901', 'tb-review-10481-902')
    expect(await handler.handleInbound(wrongJob, boundAttrs)).toMatchObject({ action: 'ignored' })
    expect(submissions).toEqual([])
    expect(updates).toEqual([])
  })

  test('recovers durable request binding after restart with advisory correlation', async () => {
    const submissions: unknown[] = []
    const updates: unknown[] = []
    const handler = new TaskboardReplyHandler({ runs: {
      async createOrReuse() { return null },
      async findByJob() {
        return {
          id: 91,
          status: 'spawning',
          task_id: 10481,
          role: 'code-reviewer',
          agent_id: 'configured-reviewer',
          dispatched_agent_id: 'agent-code-reviewer',
          trigger_event_id: 'tb-review-10481-901',
          dispatch_job_id: 'tb-review-10481-901',
          dispatch_thread_key: 'taskboard:task:10481:review:code-reviewer:901',
          dispatch_message_id: 'bound-corr',
          review_request_id: 901,
          review_commit_sha: 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa',
        }
      },
      async update(runId, update) { updates.push({ runId, update }) },
      async submitReview(requestId, role, submission) { submissions.push({ requestId, role, submission }); return { action: 'submitted', verdict: submission.verdict } },
    } })
    // Review #831 G2-R2-1: a record rebuilt after a restart proves no route, so the reply attests the commit.
    const content = JSON.stringify({
      schema: 'codex.job.completed.v1', job_id: 'tb-review-10481-901', status: 'completed',
      commit_sha: 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa',
      output: JSON.stringify({ taskboard_review_result: { verdict: 'APPROVE' } }),
    })
    expect(await handler.handleInbound(content, { ...boundAttrs, corr: 'forwarded-worker-request' })).toMatchObject({ action: 'updated' })
    expect(submissions).toHaveLength(1)
    expect(updates.at(-1)).toMatchObject({ runId: 91, update: { status: 'succeeded' } })
  })

  test('accepts an absent optional corr when sender thread job task request role and commit all match', async () => {
    const submissions: unknown[] = []
    const handler = new TaskboardReplyHandler({ runs: {
      async createOrReuse() { return null },
      async update() {},
      async submitReview(requestId, role, submission) {
        submissions.push({ requestId, role, submission })
        return { action: 'submitted', verdict: submission.verdict }
      },
    } })
    handler.track(boundPending())
    const attrs = { ...boundAttrs }
    delete (attrs as any).corr
    const result = await handler.handleInbound(JSON.stringify({
      schema: 'codex.job.completed.v1', job_id: 'tb-review-10481-901', status: 'completed',
      output: JSON.stringify({ taskboard_review_result: { verdict: 'APPROVE' } }),
    }), attrs)
    expect(result).toMatchObject({ action: 'updated', run_id: 91 })
    expect(submissions).toHaveLength(1)
  })

  test('recovers a durably admitted tuple after restart when the authenticated terminal omits corr', async () => {
    const submissions: unknown[] = []
    const handler = new TaskboardReplyHandler({ runs: {
      async createOrReuse() { return null },
      async findByJob() {
        return {
          id: 91, status: 'spawning', task_id: 10481, role: 'code-reviewer',
          agent_id: 'configured-reviewer', dispatched_agent_id: 'agent-code-reviewer',
          trigger_event_id: 'tb-review-10481-901', dispatch_job_id: 'tb-review-10481-901',
          dispatch_thread_key: 'taskboard:task:10481:review:code-reviewer:901',
          dispatch_message_id: 'bound-corr', review_request_id: 901,
          review_commit_sha: 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa',
        }
      },
      async update() {},
      async submitReview(requestId, role, submission) {
        submissions.push({ requestId, role, submission })
        return { action: 'submitted', verdict: submission.verdict }
      },
    } })
    const attrs = { ...boundAttrs }
    delete (attrs as any).corr
    // Review #831 G2-R2-1: a record rebuilt after a restart proves no route, so the reply attests the commit.
    expect(await handler.handleInbound(JSON.stringify({
      schema: 'codex.job.completed.v1', job_id: 'tb-review-10481-901', status: 'completed',
      commit_sha: 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa',
      output: JSON.stringify({ taskboard_review_result: { verdict: 'APPROVE' } }),
    }), attrs)).toMatchObject({ action: 'updated', run_id: 91 })
    expect(submissions).toHaveLength(1)
  })

  test('uses only immutable request-bound commit and rejects worker substitution', async () => {
    const submissions: any[] = []
    const handler = new TaskboardReplyHandler({ runs: {
      async createOrReuse() { return null }, async update() {}, async postComment() {},
      async getTaskCommitSha() { throw new Error('must not fetch newer task head') },
      async submitReview(requestId, role, submission) { submissions.push({ requestId, role, submission }); return { action: 'submitted', verdict: submission.verdict } },
    } })
    handler.track(boundPending())
    await handler.handleInbound(JSON.stringify({
      schema: 'codex.job.completed.v1', job_id: 'tb-review-10481-901', status: 'completed',
      output: JSON.stringify({ taskboard_review_result: { verdict: 'APPROVE', commit_sha: 'bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb' } }),
    }), boundAttrs)
    expect(submissions).toEqual([])
  })

  test('redacts adversarial auth and provider canaries from run fields, comments, and logs', async () => {
    const updates: any[] = []
    const comments: any[] = []
    const logs: any[] = []
    const handler = new TaskboardReplyHandler({
      log: (...args) => logs.push(args),
      runs: {
        async createOrReuse() { return null },
        async update(runId, update) { updates.push({ runId, update }) },
        async postComment(taskId, agent, content) { comments.push({ taskId, agent, content }) },
      },
    })
    handler.track(boundPending())
    const canaries = [
      'basic-canary-YWxpY2U6c2VjcmV0',
      'url-pass-canary',
      'ghp_' + 'abcd12345'.repeat(4),
      'sk-proj-' + 'abcd12345'.repeat(4),
      ['xoxb','1'.repeat(10),'a'.repeat(26)].join('-'),
      ['eyJhbGciOiJIUzI1NiJ9','eyJzdWIiOiJjYW5hcnkifQ','signaturecanary'].join('.'),
    ]
    await handler.handleInbound(JSON.stringify({
      schema: 'codex.job.failed.v1', job_id: 'tb-review-10481-901',
      error: `Authorization: Basic ${canaries[0]} ${exampleUrl('https','user',canaries[1])}/path ${canaries.slice(2).join(' ')} cookie=session-canary`,
    }), boundAttrs)
    const serialized = JSON.stringify({ updates, comments, logs })
    for (const canary of canaries) expect(serialized).not.toContain(canary)
    expect(serialized).not.toContain('session-canary')
    expect(serialized).toContain('[REDACTED]')
  })

  test('redacts and bounds rejection reasons and result refs with credential-shaped canaries', () => {
    const canary = 'ghp_' + 'abcd12345'.repeat(4)
    const pending = boundPending()
    const completed = buildCodexReplyComment({
      kind: 'completed', job_id: pending.job_id, status: 'completed', from: pending.target,
      result_ref: `${exampleUrl('https','basic-user','basic-pass-canary')}/result?token=${canary}`,
      msg: {},
    }, pending)
    const rejected = buildCodexReplyComment({
      kind: 'rejected', job_id: pending.job_id, from: pending.target,
      reason: `Authorization: Basic ${canary}`,
      detail: `private-key=${canary}`,
      msg: {},
    }, pending)
    expect(`${completed}\n${rejected}`).not.toContain(canary)
    expect(completed).not.toContain('basic-pass-canary')
    expect(`${completed}\n${rejected}`).toContain('[REDACTED]')
    expect(completed.length).toBeLessThan(1_500)
    expect(rejected.length).toBeLessThan(1_500)
  })

  test('redacts worker canaries before verdict transport and durable retry persistence', async () => {
    const canary = 'github_pat_' + 'abcd12345'.repeat(4)
    const updates: any[] = []
    const submissions: any[] = []
    const handler = new TaskboardReplyHandler({ runs: {
      async createOrReuse() { return null },
      async update(runId, update) { updates.push({ runId, update }) },
      async submitReview(_requestId, _role, submission) {
        submissions.push(submission)
        return { action: 'failed', reason: 'server_failure', status: 503 }
      },
    } })
    handler.track(boundPending())
    await handler.handleInbound(JSON.stringify({
      schema: 'codex.job.completed.v1', job_id: 'tb-review-10481-901', status: 'completed',
      output: JSON.stringify({ taskboard_review_result: {
        verdict: 'REQUEST_CHANGES', findings_md: `Authorization: Basic ${canary}`,
        findings: [{ severity: 'high', message: `${exampleUrl('https','user',canary)}`, file: `token=${canary}` }],
      } }),
    }), boundAttrs)
    const serialized = JSON.stringify({ submissions, updates })
    expect(serialized).not.toContain(canary)
    expect(serialized).toContain('[REDACTED')
    expect(updates.at(-1)).toMatchObject({ update: { status: 'running', failure_class: 'review_writeback_pending' } })
  })

  test('retries a persisted writeback after restart and terminalizes only after canonical success', async () => {
    const updates: any[] = []
    const run = {
      id: 91,
      status: 'running',
      failure_class: 'review_writeback_pending',
      task_id: 10481,
      role: 'code-reviewer',
      review_request_id: 901,
      review_writeback_verdict: 'APPROVE',
      review_writeback_commit_sha: 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa',
      review_writeback_findings_md: 'Reviewed.',
      review_writeback_findings_json: '[]',
    }
    const handler = new TaskboardReplyHandler({ runs: {
      async createOrReuse() { return null },
      async findPendingWritebacks() { return run.failure_class === 'review_writeback_pending' ? [run] : [] },
      async update(runId, update) { updates.push({ runId, update }) },
      async submitReview() { return { action: 'idempotent', verdict: 'APPROVE', review_id: 777 } },
    } })
    expect(await handler.retryPendingWritebacks()).toBe(1)
    expect(updates.at(-1)).toMatchObject({ runId: 91, update: { status: 'succeeded', failure_class: null } })
  })

  test('terminalizes an authenticated canonical writeback conflict once instead of retrying forever', async () => {
    const updates: any[] = []
    const run = {
      id: 91, status: 'running', failure_class: 'review_writeback_pending', task_id: 10481,
      role: 'code-reviewer', review_request_id: 901, review_writeback_verdict: 'APPROVE',
      review_writeback_commit_sha: 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa',
      review_writeback_findings_md: 'Reviewed.', review_writeback_findings_json: '[]',
    }
    let submissions = 0
    const handler = new TaskboardReplyHandler({ runs: {
      async createOrReuse() { return null },
      async findPendingWritebacks() { return run.failure_class === 'review_writeback_pending' ? [run] : [] },
      async update(runId, update) { updates.push({ runId, update }); Object.assign(run, update) },
      async submitReview() { submissions++; return { action: 'conflict', reason: 'server_conflict', status: 409 } },
    } })
    expect(await handler.retryPendingWritebacks()).toBe(1)
    expect(await handler.retryPendingWritebacks()).toBe(0)
    expect(submissions).toBe(1)
    expect(updates).toHaveLength(1)
    expect(updates[0]).toMatchObject({ runId: 91, update: {
      status: 'failed', failure_class: 'review_writeback_server_conflict',
      failure_detail: 'action=conflict reason=server_conflict status=409',
      review_writeback_verdict: null, review_writeback_findings_json: null,
    } })
  })

  test('keeps recovered transport and server writeback failures retryable', async () => {
    for (const result of [
      { action: 'failed', reason: 'transport_failure' } as const,
      { action: 'failed', reason: 'server_failure', status: 503 } as const,
    ]) {
      const updates: any[] = []
      const handler = new TaskboardReplyHandler({ runs: {
        async createOrReuse() { return null },
        async findPendingWritebacks() { return [{
          id: 91, status: 'running', failure_class: 'review_writeback_pending', role: 'code-reviewer', review_request_id: 901,
          review_writeback_verdict: 'APPROVE', review_writeback_commit_sha: 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa',
          review_writeback_findings_md: 'Reviewed.', review_writeback_findings_json: '[]',
        }] },
        async update(runId, update) { updates.push({ runId, update }) },
        async submitReview() { return result },
      } })
      expect(await handler.retryPendingWritebacks()).toBe(0)
      expect(updates).toHaveLength(1)
      expect(updates[0]).toMatchObject({ runId: 91, update: { status: 'running', failure_class: 'review_writeback_pending' } })
    }
  })

  test('terminalizes malformed recovered writeback state without submitting it', async () => {
    const updates: any[] = []
    const handler = new TaskboardReplyHandler({ runs: {
      async createOrReuse() { return null },
      async findPendingWritebacks() { return [{ id: 92, status: 'running', failure_class: 'review_writeback_pending', role: 'code-reviewer', review_request_id: 901 }] },
      async update(runId, update) { updates.push({ runId, update }) },
      async submitReview() { throw new Error('must not submit malformed state') },
    } })
    expect(await handler.retryPendingWritebacks()).toBe(1)
    expect(updates[0]).toMatchObject({ runId: 92, update: {
      status: 'failed', failure_class: 'review_writeback_invalid_stored_submission',
      review_writeback_verdict: null, review_writeback_findings_json: null,
    } })
  })

  test('claims through the canonical endpoint and never posts the legacy create (#11240)', async () => {
    // The Taskboard answers `POST /api/agent-runs` with 409 `agent_run_claim_required` whenever the
    // body carries a trigger_event_id and a dispatcher source_component, so that request must never
    // be issued: it cannot succeed and it produced nine days of silent zero-dispatch.
    const { calls, result } = await withClaimFetch([claimOk()], (store) =>
      store.createOrReuse(statusEvent(), 'codex-gw-dev'))
    expect(calls.map((c) => c.url)).toEqual(['http://taskboard.local/api/agent-runs/claim'])
    expect(calls[0].method).toBe('POST')
    expect(calls[0].body).toMatchObject({
      contract_version: '1',
      task_id: 10481,
      source_component: 'a2a-taskboard-dispatcher',
      status: 'queued',
      agent_id: 'codex-gw-dev',
      fire_generation: 12,
      trigger_event_id: 'tb-evt-10481-12',
      claimant_id: CLAIM_CLAIMANT,
      dispatch_job_id: 'tb-10481-12',
    })
    expect(result).toMatchObject({ id: 4242, dispatch_claim_allowed: true, dispatch_claim_disposition: 'acquired' })
  })

  test('surfaces a claim HTTP failure as a throw rather than a silent null run', async () => {
    const { error } = await withClaimFetch([{ status: 403, body: { detail: 'agent_run_dispatch_access_required' } }], (store) =>
      store.createOrReuse(statusEvent(), 'codex-gw-dev'))
    expect(error).toContain('agent_run_claim_failed:403')
  })

  test('stamps every update of a claimed run with its fencing credentials', async () => {
    // Once a claim sets a fence, an unfenced PATCH is rejected 409 `stale_agent_run_claim`; the run
    // would be created and then frozen at queued forever.
    const { calls } = await withClaimFetch([claimOk(), { status: 200, body: {} }], async (store) => {
      await store.createOrReuse(statusEvent(), 'codex-gw-dev')
      await store.update(4242, { status: 'dispatching' })
    })
    expect(calls[1].url).toBe('http://taskboard.local/api/agent-runs/4242')
    expect(calls[1].method).toBe('PATCH')
    expect(calls[1].body).toEqual({
      status: 'dispatching',
      claim_token: CLAIM_TOKEN,
      claim_fencing_token: 1,
    })
  })

  test('refuses an unfenced mutation locally when the run cannot be recovered (#11240)', async () => {
    // Ticket #11240: "fail closed locally when missing". An unfenced PATCH would be refused by the
    // server as 409 stale_agent_run_claim anyway; refusing here keeps the failure diagnosable.
    // The run is queued, so claim/recover cannot restore ownership (it accepts spawning/running).
    const { calls, error } = await withClaimFetch(
      [{ status: 200, body: { id: 777, status: 'queued', dispatch_job_id: 'tb-1', dispatch_thread_key: 'k' } }],
      (store) => store.update(777, { status: 'failed', failure_class: 'endpoint_timeout' }),
    )
    expect(error).toContain('agent_run_update_unfenced_refused')
    // A GET to decide recoverability is allowed; a PATCH without credentials is not.
    expect(calls.filter((c) => c.method === 'PATCH')).toEqual([])
  })

  test('a refused claim yields no credentials, so a later update refuses rather than going unfenced', async () => {
    const { calls, error } = await withClaimFetch(
      [claimRefused('already_dispatched'), { status: 200, body: { id: 4242, status: 'running' } }],
      async (store) => {
        await store.createOrReuse(statusEvent(), 'codex-gw-dev')
        await store.update(4242, { status: 'failed', failure_class: 'endpoint_timeout' })
      },
    )
    expect(error).toContain('agent_run_update_unfenced_refused')
    expect(calls.filter((c) => c.method === 'PATCH')).toEqual([])
  })

  test('recovers an expired claim and retries the terminal write (#11240 F2)', async () => {
    // A real worker outlives the 600s lease. update_agent_run then refuses ANY mutation of a
    // non-terminal fenced row with 409 agent_run_claim_expired, and the fence is never cleared, so
    // without recovery the run is stuck at spawning permanently.
    const admitted = {
      id: 4242, status: 'spawning',
      dispatch_job_id: 'tb-10481-12', dispatch_thread_key: 'taskboard:task:10481:run:12',
      dispatch_message_id: 'msg-9', dispatched_agent_id: 'codex-gw-pm',
    }
    const { calls, error } = await withClaimFetch([
      claimOk(),                                                     // 1 claim
      { status: 409, body: { detail: 'agent_run_claim_expired' } },  // 2 PATCH refused
      { status: 200, body: admitted },                               // 3 GET run
      recoverOk(7),                                                  // 4 recover
      { status: 200, body: { ...admitted, status: 'succeeded' } },   // 5 PATCH retried
    ], async (store) => {
      await store.createOrReuse(statusEvent(), 'codex-gw-dev')
      await store.update(4242, { status: 'succeeded' })
    })
    expect(error).toBe('')
    expect(calls.map((c) => `${c.method} ${c.url.replace('http://taskboard.local', '')}`)).toEqual([
      'POST /api/agent-runs/claim',
      'PATCH /api/agent-runs/4242',
      'GET /api/agent-runs/4242',
      'POST /api/agent-runs/4242/claim/recover',
      'PATCH /api/agent-runs/4242',
    ])
    // Recovery sends the exact correlation tuple the admission PATCH wrote; the server matches it
    // field for field and rejects otherwise.
    expect(calls[3].body).toMatchObject({
      contract_version: '1',
      claimant_id: CLAIM_CLAIMANT,
      dispatch_job_id: 'tb-10481-12',
      dispatch_thread_key: 'taskboard:task:10481:run:12',
      dispatch_message_id: 'msg-9',
      dispatched_agent_id: 'codex-gw-pm',
    })
    // The retry carries the ROTATED fence, not the original one.
    expect(calls[4].body).toEqual({ status: 'succeeded', claim_token: RECOVER_TOKEN, claim_fencing_token: 7 })
  })

  test('recovers ownership for a run this process never claimed, then writes (#11240 F2)', async () => {
    // The restart case: the dispatcher comes back with an empty credential map and a worker's
    // terminal reply arrives for a run it admitted before the restart. Recovery is what makes that
    // write possible without redispatching.
    const admitted = {
      id: 4242, status: 'running',
      dispatch_job_id: 'tb-10481-12', dispatch_thread_key: 'taskboard:task:10481:run:12',
      dispatch_message_id: 'msg-9', dispatched_agent_id: 'codex-gw-pm',
    }
    const { calls, error } = await withClaimFetch([
      { status: 200, body: admitted },                              // GET to assess recoverability
      recoverOk(4),                                                 // recover
      { status: 200, body: { ...admitted, status: 'succeeded' } },  // fenced write
    ], (store) => store.update(4242, { status: 'succeeded' }))
    expect(error).toBe('')
    expect(calls.map((c) => `${c.method} ${c.url.replace('http://taskboard.local', '')}`)).toEqual([
      'GET /api/agent-runs/4242',
      'POST /api/agent-runs/4242/claim/recover',
      'PATCH /api/agent-runs/4242',
    ])
    expect(calls[2].body).toEqual({ status: 'succeeded', claim_token: RECOVER_TOKEN, claim_fencing_token: 4 })
  })

  test('reuses recovered credentials for a subsequent write without recovering twice', async () => {
    const admitted = {
      id: 4242, status: 'running',
      dispatch_job_id: 'tb-1', dispatch_thread_key: 'k',
      dispatch_message_id: 'm', dispatched_agent_id: 'a',
    }
    const { calls, error } = await withClaimFetch([
      { status: 200, body: admitted },
      recoverOk(4),
      { status: 200, body: admitted },
      { status: 200, body: admitted },
    ], async (store) => {
      await store.update(4242, { status: 'running' })
      await store.update(4242, { failure_class: null })
    })
    expect(error).toBe('')
    expect(calls.filter((c) => c.url.includes('/claim/recover'))).toHaveLength(1)
    expect(calls.filter((c) => c.method === 'PATCH')).toHaveLength(2)
  })

  test('refuses rather than retrying unfenced when recovery is impossible', async () => {
    const { calls, error } = await withClaimFetch([
      claimOk(),
      { status: 409, body: { detail: 'agent_run_claim_expired' } },
      { status: 200, body: { id: 4242, status: 'spawning', dispatch_job_id: 'tb-1', dispatch_thread_key: 'k' } },
    ], async (store) => {
      await store.createOrReuse(statusEvent(), 'codex-gw-dev')
      await store.update(4242, { status: 'succeeded' })
    })
    // Correlation tuple incomplete -> recover would be refused, so no second PATCH is attempted.
    expect(error).toContain('agent_run_update_claim_unrecoverable')
    expect(calls.filter((c) => c.method === 'PATCH')).toHaveLength(1)
  })

  test('does not treat a lifecycle 409 as a fencing problem', async () => {
    const { calls, error } = await withClaimFetch([
      claimOk(),
      { status: 409, body: { detail: 'agent_run_terminal_immutable' } },
    ], async (store) => {
      await store.createOrReuse(statusEvent(), 'codex-gw-dev')
      await store.update(4242, { status: 'succeeded' })
    })
    expect(error).toContain('agent_run_update_failed:409')
    // No recovery attempt: the fence was fine, the transition was not.
    expect(calls.filter((c) => c.url.includes('/claim/recover'))).toEqual([])
  })

  test('transport exceptions become retryable classified run failures', async () => {
    const event = reviewRequestEvent()
    const updates: any[] = []
    const result = await withEnv({ TASKBOARD_DISPATCH_REVIEW_AGENT_ID_CODE_REVIEWER: 'agent-code-reviewer' }, () => processReviewTransportEvent(event, {
      sender: { async send() { throw new Error('Authorization: Bearer never-log-this') } },
      runs: {
        async createOrReuse() { return { id: 91, status: 'queued', trigger_event_id: event.event_id } },
        async update(runId, update) { updates.push({ runId, update }) },
      },
    }, { defaultCwd: '/project/example-analysis' }))
    expect(result).toMatchObject({ action: 'dispatch_failed', error: 'endpoint_transport_drop' })
    expect(updates.at(-1)).toEqual({
      runId: 91,
      update: {
        status: 'preflight_failed',
        failure_class: 'endpoint_transport_drop',
        failure_detail: 'endpoint_transport_drop',
      },
    })
    expect(JSON.stringify({ result, updates })).not.toContain('never-log-this')
  })

  test('rejects no-corr recovery for every queued, dispatching, or incomplete admission tuple', async () => {
    for (const run of [
      { status: 'queued' },
      { status: 'dispatching', dispatch_message_id: 'bound-corr' },
      { status: 'spawning', dispatch_message_id: undefined },
      { status: 'spawning', dispatch_message_id: 'bound-corr', dispatched_agent_id: undefined },
      { status: 'spawning', dispatch_message_id: 'bound-corr', dispatched_agent_id: 'agent-code-reviewer', review_commit_sha: undefined },
    ]) {
      let mutations = 0
      const handler = new TaskboardReplyHandler({ runs: {
        async createOrReuse() { return null },
        async findByJob() { return {
          ...boundPending(), id: 91, role: 'code-reviewer', agent_id: 'agent-code-reviewer',
          dispatch_job_id: 'tb-review-10481-901', dispatch_thread_key: boundPending().thread_key,
          ...run,
        } },
        async update() { mutations++ },
        async submitReview() { mutations++; return { action: 'submitted', verdict: 'APPROVE' } },
      } })
      const attrs = { ...boundAttrs }
      delete (attrs as any).corr
      const result = await handler.handleInbound(JSON.stringify({ schema: 'codex.job.completed.v1', job_id: 'tb-review-10481-901', status: 'completed', output: JSON.stringify({ taskboard_review_result: { verdict: 'APPROVE' } }) }), attrs)
      expect(result).toMatchObject({ action: 'ignored' })
      expect(mutations).toBe(0)
    }
  })

  test('review dispatch permits absent optional correlation after persisting the immutable tuple', async () => {
    const event = reviewRequestEvent()
    const result = await withEnv({ TASKBOARD_DISPATCH_REVIEW_AGENT_ID_CODE_REVIEWER: 'agent-code-reviewer' }, () => processReviewTransportEvent(event, {
      sender: { async send() { return { ok: true, target_agent_id: 'agent-code-reviewer' } } },
      runs: { async createOrReuse() { return { id: 91, status: 'queued' } }, async update() {} },
    }, { defaultCwd: '/project/example-analysis' }))
    expect(result).toMatchObject({ action: 'sent', target: 'agent-code-reviewer', job_id: 'tb-review-10481-901' })
  })

  test('review dispatch fails retryably when correlation persistence fails', async () => {
    const event = reviewRequestEvent()
    let updates = 0
    const result = await withEnv({ TASKBOARD_DISPATCH_REVIEW_AGENT_ID_CODE_REVIEWER: 'agent-code-reviewer' }, () => processReviewTransportEvent(event, {
      sender: { async send() { return { ok: true, id: 'bound-corr', target_agent_id: 'agent-code-reviewer' } } },
      runs: { async createOrReuse() { return { id: 91, status: 'queued' } }, async update() { if (++updates > 1) throw new Error('db down') } },
    }, { defaultCwd: '/project/example-analysis' }))
    expect(result).toMatchObject({ action: 'dispatch_failed', error: 'dispatch_state_persist_failed' })
  })

  test('persists transport correlation and suppresses replay after process-local idempotency loss', async () => {
    let sends = 0
    const event = reviewRequestEvent()
    const updates: any[] = []
    const run = { id: 91, status: 'queued', trigger_event_id: event.event_id }
    const deps = {
      sender: { async send() { sends++; return { ok: true, id: 'bound-corr', target_agent_id: 'agent-code-reviewer' } } },
      runs: {
        async createOrReuse() { return { ...run } },
        async update(runId: number, update: Record<string, unknown>) { updates.push({ runId, update }); Object.assign(run, update) },
      },
    }
    await withEnv({ TASKBOARD_DISPATCH_REVIEW_AGENT_ID_CODE_REVIEWER: 'agent-code-reviewer' }, () => processReviewTransportEvent(event, deps, { defaultCwd: '/project/example-analysis' }))
    expect(updates.at(-1)).toEqual({
      runId: 91,
      update: {
        status: 'spawning',
        session_id: 'tb-review-10481-901',
        dispatch_job_id: 'tb-review-10481-901',
        dispatch_thread_key: 'taskboard:task:10481:review:code-reviewer:901',
        dispatch_message_id: 'bound-corr',
        dispatched_agent_id: 'agent-code-reviewer',
      },
    })
    const replay = await withEnv({ TASKBOARD_DISPATCH_REVIEW_AGENT_ID_CODE_REVIEWER: 'agent-code-reviewer' }, () => processReviewTransportEvent(event, deps, { defaultCwd: '/project/example-analysis' }))
    expect(replay).toEqual({ action: 'ignored', reason: 'duplicate', event_id: event.event_id })
    expect(sends).toBe(1)
  })
})

describe('taskboard dispatch claim authority (#11240)', () => {
  function claimingRuns(run: Record<string, unknown>, sends: string[], updates: any[]) {
    return {
      async createOrReuse() { return run as any },
      async update(runId: number, update: Record<string, unknown>) { updates.push({ runId, update }) },
    }
  }

  test.each([
    ['already_dispatched', undefined],
    ['duplicate', 'duplicate_event'],
    ['obsolete', 'obsolete_task_event'],
    ['terminal_replay', 'transport_admitted'],
  ])('does not dispatch when the claim answers %s', async (disposition, authority) => {
    const sends: string[] = []
    const updates: any[] = []
    const result = await processTaskboardEvent(statusEvent(), {
      sender: { async send(target: string) { sends.push(target); return { ok: true, id: 'm-1' } } },
      runs: claimingRuns({
        id: 4242,
        status: 'queued',
        dispatch_claim_allowed: false,
        dispatch_claim_disposition: disposition,
        dispatch_claim_retryable: false,
        ...(authority ? { dispatch_claim_settlement_authority: authority } : {}),
      }, sends, updates),
    }, { defaultCwd: '/project/example-analysis' })
    expect(result).toEqual({
      action: 'ignored',
      reason: 'claim_not_dispatchable',
      event_id: 'tb-evt-10481-12',
      claim_disposition: disposition,
    })
    // No worker launched and no state written: the claim already settled this event.
    expect(sends).toEqual([])
    expect(updates).toEqual([])
  })

  test('a busy claim is a retryable dispatch failure, not an ack', async () => {
    // `busy` means a live lease on a still-queued run. Acking would drop the fire if the lease
    // owner died before admission.
    const sends: string[] = []
    const updates: any[] = []
    const result = await processTaskboardEvent(statusEvent(), {
      sender: { async send(target: string) { sends.push(target); return { ok: true, id: 'm-1' } } },
      runs: claimingRuns({
        id: 4242,
        status: 'queued',
        dispatch_claim_allowed: false,
        dispatch_claim_disposition: 'busy',
        dispatch_claim_retryable: true,
      }, sends, updates),
    }, { defaultCwd: '/project/example-analysis' })
    expect(result).toMatchObject({
      action: 'dispatch_failed',
      event_id: 'tb-evt-10481-12',
      agent_run_id: 4242,
      error: 'agent_run_claim_busy',
    })
    expect(sends).toEqual([])
  })

  test('marks the idempotency key for a settled refusal but not for a busy one', async () => {
    const marked: string[] = []
    const idempotency = {
      has: () => false,
      mark: (k: string) => { marked.push(k) },
    }
    const sends: string[] = []
    const updates: any[] = []
    await processTaskboardEvent(statusEvent(), {
      sender: { async send() { return { ok: true, id: 'm-1' } } },
      idempotency,
      runs: claimingRuns({ id: 1, dispatch_claim_allowed: false, dispatch_claim_disposition: 'duplicate', dispatch_claim_retryable: false }, sends, updates),
    }, { defaultCwd: '/project/example-analysis' })
    expect(marked).toEqual(['tb-evt-10481-12'])

    marked.length = 0
    await processTaskboardEvent(statusEvent(), {
      sender: { async send() { return { ok: true, id: 'm-1' } } },
      idempotency,
      runs: claimingRuns({ id: 1, dispatch_claim_allowed: false, dispatch_claim_disposition: 'busy', dispatch_claim_retryable: true }, sends, updates),
    }, { defaultCwd: '/project/example-analysis' })
    expect(marked).toEqual([])
  })

  test('an allowed claim still dispatches and admits the run', async () => {
    const sends: string[] = []
    const updates: any[] = []
    const result = await processTaskboardEvent(statusEvent(), {
      sender: { async send(target: string) { sends.push(target); return { ok: true, id: 'msg-9' } } },
      runs: claimingRuns({
        id: 4242,
        status: 'queued',
        dispatch_claim_allowed: true,
        dispatch_claim_disposition: 'acquired',
      }, sends, updates),
    }, { defaultCwd: '/project/example-analysis' })
    expect(result).toMatchObject({ action: 'sent', agent_run_id: 4242, job_id: 'tb-10481-12' })
    expect(sends).toHaveLength(1)
    // The admission update must carry the full correlation tuple or the Taskboard rejects the
    // queued -> spawning transition with `agent_run_admission_correlation_incomplete`.
    expect(updates.at(-1).update).toMatchObject({
      status: 'spawning',
      dispatch_job_id: 'tb-10481-12',
      dispatch_thread_key: 'taskboard:task:10481:run:12',
      dispatch_message_id: 'msg-9',
      // The route target comes from the event payload's agent_id, not from the claim.
      dispatched_agent_id: 'codex-gw-pm',
    })
  })

  test('a store that reports no claim verdict still dispatches (in-memory and test stores)', async () => {
    const sends: string[] = []
    const updates: any[] = []
    const result = await processTaskboardEvent(statusEvent(), {
      sender: { async send(target: string) { sends.push(target); return { ok: true, id: 'm-1' } } },
      runs: claimingRuns({ id: 7, status: 'queued' }, sends, updates),
    }, { defaultCwd: '/project/example-analysis' })
    expect(result).toMatchObject({ action: 'sent' })
    expect(sends).toHaveLength(1)
  })
})

describe('taskboard dispatcher message failure diagnostics (#11240)', () => {
  test('names the error, the event id and the task id', () => {
    const line = describeTaskboardMessageFailure(
      new Error('agent_run_claim_failed:409'),
      statusEvent(),
    )
    expect(line).toBe(
      '[a2a-taskboard-dispatcher] message_failed event=tb-evt-10481-12 task=10481 error=agent_run_claim_failed:409',
    )
  })

  test('falls back to the idempotency event id when the envelope lacks a top-level one', () => {
    const event: any = statusEvent()
    delete event.event_id
    expect(describeTaskboardMessageFailure(new Error('boom'), event))
      .toContain('event=tb-evt-10481-12')
  })

  test('still logs the error when the payload could not be decoded at all', () => {
    const line = describeTaskboardMessageFailure(new SyntaxError('Unexpected token }'), null)
    expect(line).toContain('event=unknown')
    expect(line).toContain('task=unknown')
    expect(line).toContain('error=Unexpected token }')
  })

  test('redacts credentials that an upstream error echoed back', () => {
    const line = describeTaskboardMessageFailure(
      new Error('request failed: Authorization: Bearer tb-live-secret-value'),
      statusEvent(),
    )
    expect(line).not.toContain('tb-live-secret-value')
    expect(line).toContain('[REDACTED]')
  })

  test('collapses newlines so one failure stays one log line', () => {
    const line = describeTaskboardMessageFailure(new Error('line one\nline two'), statusEvent())
    expect(line).not.toContain('\n')
    expect(line).toContain('line one line two')
  })
})

describe('taskboard review claim binding (#11240 F1)', () => {
  // WHY: the claim endpoint's review branch and its fire_generation branch are mutually exclusive.
  // A review claim sent WITHOUT the binding has its liveness judged by the task's generation, and
  // consecutive review requests for one task are emitted at consecutive generations -- so the
  // earlier request is already stale when the next is enqueued and gets settled `obsolete` and
  // acked away. The binding is what keys the claim on the review request's own identity.
  test('a commitless review claim carries request id, cycle and the commitless marker', async () => {
    const { calls, result } = await withClaimFetch([claimOk()], (store) =>
      store.createOrReuse(reviewRequestEvent({
        payload: {
          ...reviewRequestEvent().payload,
          review_request: { ...(reviewRequestEvent().payload as any).review_request, commit_sha: null, commitless: true },
        },
      } as any), 'agent-code-reviewer'))
    expect(result).toMatchObject({ id: 4242, dispatch_claim_allowed: true })
    expect(calls[0].body).toMatchObject({
      review_request_id: 901,
      review_cycle: 1,
      review_commitless: true,
    })
    expect('review_commit_sha' in calls[0].body).toBe(false)
  })

  test('a commit-bound review claim carries the normalized SHA and commitless:false', async () => {
    const { calls } = await withClaimFetch([claimOk()], (store) =>
      store.createOrReuse(reviewRequestEvent(), 'agent-code-reviewer'))
    expect(calls[0].body).toMatchObject({
      review_request_id: 901,
      review_cycle: 1,
      review_commit_sha: 'bed858bb86385d3dd22e73aa4d5c5c0f2b7d0297',
      review_commitless: false,
    })
  })

  test('a PR-bound review claim carries all three repository coordinates', async () => {
    const base = reviewRequestEvent()
    const event = {
      ...base,
      payload: {
        ...base.payload,
        review_request: {
          ...(base.payload as any).review_request,
          repo_owner: 'sample-owner', repo_name: 'alloyium', pr_number: 199,
        },
      },
    } as any
    const { calls } = await withClaimFetch([claimOk()], (store) => store.createOrReuse(event, 'agent-code-reviewer'))
    expect(calls[0].body).toMatchObject({
      review_repo_owner: 'sample-owner',
      review_repo_name: 'alloyium',
      review_pr_number: 199,
      review_commit_sha: 'bed858bb86385d3dd22e73aa4d5c5c0f2b7d0297',
      review_commitless: false,
    })
  })

  test('normalizes an upper-case SHA the way the server does before comparing targets', async () => {
    // The server compares the submitted target against normalize_commit_sha(stored) == trimmed,
    // lower-cased. A mixed-case SHA sent verbatim would be a target mismatch, not a match.
    const base = reviewRequestEvent()
    const event = {
      ...base,
      payload: {
        ...base.payload,
        review_request: { ...(base.payload as any).review_request, commit_sha: '  BED858BB86385D3DD22E73AA4D5C5C0F2B7D0297  ' },
      },
    } as any
    const { calls } = await withClaimFetch([claimOk()], (store) => store.createOrReuse(event, 'agent-code-reviewer'))
    expect(calls[0].body.review_commit_sha).toBe('bed858bb86385d3dd22e73aa4d5c5c0f2b7d0297')
  })

  test('fails closed and issues no claim when the review cycle is missing', async () => {
    // Downgrading to "no binding" here is what silently discards the fire. Refusing makes the
    // message nak and stay actionable.
    const base = reviewRequestEvent()
    const rr = { ...(base.payload as any).review_request }
    delete rr.cycle
    const event = { ...base, payload: { ...base.payload, review_request: rr, review_cycle: undefined } } as any
    const { calls, error } = await withClaimFetch([claimOk()], (store) =>
      store.createOrReuse(event, 'agent-code-reviewer'))
    expect(error).toContain('agent_run_claim_review_binding_unverified')
    expect(calls).toEqual([])
  })

  test('fails closed when the repository coordinates are only partly present', async () => {
    const base = reviewRequestEvent()
    const event = {
      ...base,
      payload: {
        ...base.payload,
        review_request: { ...(base.payload as any).review_request, repo_owner: 'sample-owner', repo_name: null, pr_number: null },
      },
    } as any
    const { calls, error } = await withClaimFetch([claimOk()], (store) =>
      store.createOrReuse(event, 'agent-code-reviewer'))
    expect(error).toContain('agent_run_claim_review_binding_unverified')
    expect(calls).toEqual([])
  })

  test('a status-change claim still sends no review fields at all', async () => {
    const { calls } = await withClaimFetch([claimOk()], (store) =>
      store.createOrReuse(statusEvent(), 'codex-gw-dev'))
    expect(Object.keys(calls[0].body).filter((k) => k.startsWith('review_'))).toEqual([])
  })
})

describe('taskboard message settlement (#11240 F3)', () => {
  function fakeMsg() {
    const calls: Array<{ kind: 'ack' } | { kind: 'nak'; millis?: number }> = []
    return {
      calls,
      ack() { calls.push({ kind: 'ack' }) },
      nak(millis?: number) { calls.push({ kind: 'nak', millis }) },
    }
  }

  test('naks a retryable dispatch failure WITH a delay', () => {
    // A bare nak redelivers immediately, so the whole max_deliver budget would burn in under a
    // second and a `busy` claim would be terminated before its lease could lapse.
    const msg = fakeMsg()
    const outcome = settleTaskboardMessage(
      msg,
      { action: 'dispatch_failed', event_id: 'e1', target: 't', job_id: 'j', error: 'agent_run_claim_busy' },
      60_000,
    )
    expect(outcome).toBe('nak')
    expect(msg.calls).toEqual([{ kind: 'nak', millis: 60_000 }])
  })

  test('naks with a delay when the message threw before producing a result', () => {
    const msg = fakeMsg()
    expect(settleTaskboardMessage(msg, null, 60_000)).toBe('nak')
    expect(msg.calls).toEqual([{ kind: 'nak', millis: 60_000 }])
  })

  test.each([
    ['sent', { action: 'sent', event_id: 'e1', target: 't', job_id: 'j' }],
    ['ignored', { action: 'ignored', reason: 'duplicate', event_id: 'e1' }],
    ['claim-settled', { action: 'ignored', reason: 'claim_not_dispatchable', event_id: 'e1', claim_disposition: 'obsolete' }],
  ])('acks a settled %s result', (_label, result) => {
    const msg = fakeMsg()
    expect(settleTaskboardMessage(msg, result as any, 60_000)).toBe('ack')
    expect(msg.calls).toEqual([{ kind: 'ack' }])
  })

  test('the delay defaults to a value whose max_deliver budget outlasts the default lease', () => {
    // max_deliver counts DELIVERIES and the first one costs no delay, so the span the budget
    // covers is (max_deliver - 1) x delay -- NOT max_deliver x delay. At 60s that is 9 x 60s =
    // 540s, and a `busy` message would be terminated up to a minute before the 600s lease it is
    // waiting on could lapse. `claim/recover` cannot shortcut that wait: it accepts only
    // spawning/running, and a claimant that died before the admission PATCH leaves the run queued.
    const delayMs = resolveRetryDelayMs({} as NodeJS.ProcessEnv)
    expect(delayMs).toBe(TASKBOARD_DISPATCH_RETRY_DELAY_DEFAULT_MS)
    expect((TASKBOARD_DISPATCH_MAX_DELIVER - 1) * delayMs)
      .toBeGreaterThanOrEqual(AGENT_RUN_CLAIM_DEFAULT_LEASE_SECONDS * 1000)
    // Pin the off-by-one explicitly: the old `max_deliver x delay` model passed at 60s.
    expect((TASKBOARD_DISPATCH_MAX_DELIVER - 1) * 60_000)
      .toBeLessThan(AGENT_RUN_CLAIM_DEFAULT_LEASE_SECONDS * 1000)
  })

  test('the delay is operator-overridable, and a nonsense value cannot disable it', () => {
    expect(resolveRetryDelayMs({ TASKBOARD_DISPATCH_RETRY_DELAY_MS: '15000' } as any)).toBe(15_000)
    // Falling back beats clamping to 0: a 0 delay is an immediate redelivery, which is the exact
    // failure this constant exists to prevent.
    for (const bad of ['-5', '0', 'soon', '']) {
      expect(resolveRetryDelayMs({ TASKBOARD_DISPATCH_RETRY_DELAY_MS: bad } as any))
        .toBe(TASKBOARD_DISPATCH_RETRY_DELAY_DEFAULT_MS)
    }
  })
})

describe('taskboard input claim-check', () => {
  const cap = 8192
  const makeJob = (prompt: string) => {
    const route = routeTaskboardEvent(statusEvent())
    if (route.action !== 'dispatch') throw new Error('expected dispatch')
    const job = buildCodexJobRequest(route.dispatch, { cwd: '/project/example-network', agentRunId: 1245, replyTo: 'taskboard-dispatcher' })
    job.input[0]!.text = prompt
    return job
  }

  test('small job keeps the exact serialized payload and creates no blob', async () => {
    const job = makeJob('short task')
    const redis = trackedInputBlobStore()
    let body = ''
    const sender = new A2ACodexJobSender({
      getMaxSendBytes: () => cap,
      async callTool(_name: string, args: any) { body = args.body; return toolResponse({ ok: true, id: 'small' }) },
    } as any, { requirePresence: false, redis })
    expect((await sender.send('codex-gw', job)).ok).toBe(true)
    expect(body).toBe(JSON.stringify(job))
    expect(redis.store.size).toBe(0)
    expect(redis.commands).toEqual([])
    const rejected = new A2ACodexJobSender({
      getMaxSendBytes: () => cap,
      async callTool() { return toolResponse({ ok: false, error: 'rate_limited' }) },
    } as any, { requirePresence: false, redis })
    expect((await rejected.send('codex-gw', job)).ok).toBe(false)
    expect(redis.commands).toEqual([])
  })

  test('a definite direct rejection removes exactly the new blob and records the typed failure', async () => {
    const job = makeJob('x'.repeat(25_000))
    const redis = trackedInputBlobStore()
    const updates: any[] = []
    const sender = new A2ACodexJobSender({
      getMaxSendBytes: () => cap,
      async callTool(name: string) {
        expect(name).toBe('a2a_send')
        expect(redis.store.size).toBe(1)
        return toolResponse({ ok: false, error: 'rate_limited' })
      },
    } as any, { requirePresence: false, redis })
    const event = statusEvent({ payload: { ...statusEvent().payload, task: { ...(statusEvent().payload as any).task, description: 'x'.repeat(25_000) } } })
    const result = await processTaskboardEvent(event, {
      sender,
      runs: {
        async createOrReuse() { return { id: 1245, status: 'queued' } },
        async update(_id, update) { updates.push(update) },
      },
    }, { defaultCwd: '/project/example-network' })
    expect(result).toMatchObject({ action: 'dispatch_failed', error: 'endpoint_rate_limited' })
    expect(updates.at(-1)).toMatchObject({ status: 'preflight_failed', failure_class: 'endpoint_rate_limited' })
    expect(redis.commands.filter((cmd) => cmd === 'SET')).toHaveLength(1)
    expect(redis.commands.filter((cmd) => cmd === 'DEL')).toHaveLength(1)
    expect(redis.store.size).toBe(0)
  })

  test('launch presence and broker refusal each remove their unsent blob once', async () => {
    for (const failure of ['presence', 'broker'] as const) {
      const redis = trackedInputBlobStore()
      const calls: string[] = []
      const sender = new A2ACodexJobSender({
        getMaxSendBytes: () => cap,
        async callTool(name: string) {
          calls.push(name)
          if (name === 'a2a_peer_capabilities') return toolResponse({ ok: false })
          return toolResponse({ ok: false, error: 'rate_limited' })
        },
      } as any, { delivery: 'launch', requirePresence: failure === 'presence', redis })
      const result = await sender.send('codex-gw', makeJob('x'.repeat(25_000)))
      expect(result.ok).toBe(false)
      expect(redis.commands.filter((cmd) => cmd === 'SET')).toHaveLength(1)
      expect(redis.commands.filter((cmd) => cmd === 'DEL')).toHaveLength(1)
      expect(redis.store.size).toBe(0)
      expect(calls).toEqual([failure === 'presence' ? 'a2a_peer_capabilities' : 'a2a_send'])
    }
  })

  test('a failed launch, worker admission, or rejected worker send removes the new blob', async () => {
    for (const failure of ['launch', 'worker', 'worker_send'] as const) {
      const redis = trackedInputBlobStore()
      const job = makeJob('x'.repeat(25_000))
      let sends = 0
      const sender = new A2ACodexJobSender({
        getMaxSendBytes: () => cap,
        async callTool(name: string, args: any) {
          if (name === 'a2a_send') {
            sends++
            return sends === 2 ? toolResponse({ ok: false, error: 'rate_limited' }) : toolResponse({ ok: true, id: 'launch-1' })
          }
          if (name === 'a2a-inbox-messages' && args.action === 'wait') return toolResponse({ ok: true, messages: [{
            id: 'launch-reply', from: 'codex-gw', body: JSON.stringify({
              schema: 'a2a.launch.result.v1', job_id: `launch-${job.job_id}`,
              status: failure === 'launch' ? 'failed' : 'launched',
              parent_agent_id: 'codex-gw', agent_id: 'worker-1', cwd: '/workspace/worker-1', cwd_ref: 'cwd-worker-1',
            }),
          }] })
          if (name === 'a2a_peer_capabilities') return toolResponse(failure === 'worker_send'
            ? readyCapabilities('cwd-worker-1') : { ok: false })
          return toolResponse({ ok: true })
        },
      } as any, { delivery: 'launch', requirePresence: false, redis })
      expect((await sender.send('codex-gw', job)).ok).toBe(false)
      expect(sends).toBe(failure === 'worker_send' ? 2 : 1)
      expect(redis.commands.filter((cmd) => cmd === 'SET')).toHaveLength(1)
      expect(redis.commands.filter((cmd) => cmd === 'DEL')).toHaveLength(1)
      expect(redis.store.size).toBe(0)
    }
  })

  test('ambiguous and thrown worker sends retain blobs for TTL recovery', async () => {
    for (const outcome of ['publish_failed', 'throw', 'unknown'] as const) {
      const redis = trackedInputBlobStore()
      const sender = new A2ACodexJobSender({
        getMaxSendBytes: () => cap,
        async callTool() {
          if (outcome === 'throw') throw new Error('transport unknown')
          return outcome === 'unknown' ? { content: [{ type: 'text', text: 'not JSON' }] } : toolResponse({ ok: false, error: 'publish_failed' })
        },
      } as any, { requirePresence: false, redis })
      expect((await sender.send('codex-gw', makeJob('x'.repeat(25_000)))).ok).toBe(false)
      expect(redis.commands.filter((cmd) => cmd === 'SET')).toHaveLength(1)
      expect(redis.commands.filter((cmd) => cmd === 'DEL')).toHaveLength(0)
      expect(redis.store.size).toBe(1)
    }
  })

  test('broker errors and timeouts delete the unsent worker input once', async () => {
    for (const outcome of ['publish_failed', 'throw', 'timeout', 'wait_error'] as const) {
      const redis = trackedInputBlobStore()
      let jobSends = 0
      const sender = new A2ACodexJobSender({
        getMaxSendBytes: () => cap,
        async callTool(name: string) {
          if (name === 'a2a_send') {
            jobSends++
            if (outcome === 'throw') throw new Error('broker transport unknown')
            return toolResponse(outcome === 'timeout' ? { ok: true, id: 'launch-1' } : { ok: false, error: 'publish_failed' })
          }
          return toolResponse(outcome === 'wait_error' ? { ok: false, error: 'inbox_failed' } : { ok: true, timed_out: true })
        },
      } as any, { delivery: 'launch', requirePresence: false, redis })
      expect((await sender.send('codex-gw', makeJob('x'.repeat(25_000)))).ok).toBe(false)
      expect(jobSends).toBe(1) // broker only; no worker job publication
      expect(redis.commands.filter((cmd) => cmd === 'SET')).toHaveLength(1)
      expect(redis.commands.filter((cmd) => cmd === 'DEL')).toHaveLength(1)
      expect(redis.store.size).toBe(0)
    }
  })

  test('a launch builder throw after SET deletes the unsent input once', async () => {
    await withEnv({ ALLOYIUM_CONTRACT_REQUIRED: '1', ALLOYIUM_WORKER_POLICY_ID: 'sample-gpu-v1' }, async () => {
      const redis = trackedInputBlobStore()
      const originalSend = redis.send.bind(redis)
      redis.send = async (cmd, args) => {
        const result = await originalSend(cmd, args)
        if (cmd === 'SET') {
          process.env.ALLOYIUM_CONTRACT_REQUIRED = '1'
          process.env.ALLOYIUM_WORKER_POLICY_ID = 'invalid'
        }
        return result
      }
      let calls = 0
      const sender = new A2ACodexJobSender({
        getMaxSendBytes: () => cap,
        async callTool() { calls++; throw new Error('must not publish') },
      } as any, { delivery: 'launch', requirePresence: false, redis })
      expect(await sender.send('codex-gw', makeJob('x'.repeat(25_000)))).toEqual({ ok: false, error: 'launch_preflight_failed' })
      expect(calls).toBe(0)
      expect(redis.commands.filter((cmd) => cmd === 'SET')).toHaveLength(1)
      expect(redis.commands.filter((cmd) => cmd === 'DEL')).toHaveLength(1)
      expect(redis.store.size).toBe(0)
    })
  })

  test('a caller-owned input ref survives a definite send rejection', async () => {
    const redis = trackedInputBlobStore()
    const prompt = 'x'.repeat(25_000)
    const job = makeJob('marked preview')
    job.input_preview = true
    job.input_ref = { result_ref: 'caller-owned', sha256: sha256Hex(prompt), len: prompt.length }
    redis.store.set('caller-owned', prompt)
    const sender = new A2ACodexJobSender({
      getMaxSendBytes: () => cap,
      async callTool() { return toolResponse({ ok: false, error: 'rate_limited' }) },
    } as any, { requirePresence: false, redis })
    expect((await sender.send('codex-gw', job)).ok).toBe(false)
    expect(redis.commands).toEqual([])
    expect(redis.store.get('caller-owned')).toBe(prompt)
  })

  test('repeated proven-unsent retries do not accumulate blobs', async () => {
    const redis = trackedInputBlobStore()
    const sender = new A2ACodexJobSender({
      getMaxSendBytes: () => cap,
      async callTool() { return toolResponse({ ok: false, error: 'rate_limited' }) },
    } as any, { requirePresence: false, redis })
    for (let attempt = 0; attempt < 4; attempt++) {
      expect((await sender.send('codex-gw', makeJob('x'.repeat(25_000)))).ok).toBe(false)
      expect(redis.store.size).toBe(0)
    }
    expect(redis.commands.filter((cmd) => cmd === 'SET')).toHaveLength(4)
    expect(redis.commands.filter((cmd) => cmd === 'DEL')).toHaveLength(4)
  })

  test('run-1245-sized and escape-heavy task recovers byte-identically with every correlation field', async () => {
    const prompt = ('Task 11136: 😀é中 "quoted" \\backslash\n\t' + 'x'.repeat(400)).repeat(65)
    const job = makeJob(prompt)
    const redis = trackedInputBlobStore()
    const sends: any[] = []
    const sender = new A2ACodexJobSender({
      getMaxSendBytes: () => cap,
      async callTool(name: string, args: any) {
        if (name === 'a2a_send') sends.push(args)
        return toolResponse({ ok: true, id: 'large' })
      },
    } as any, { requirePresence: false, redis })
    expect(Buffer.byteLength(JSON.stringify(job), 'utf8')).toBeGreaterThan(cap)
    expect((await sender.send('codex-gw', job)).ok).toBe(true)
    expect(sends).toHaveLength(1)
    expect(Buffer.byteLength(sends[0].body, 'utf8')).toBeLessThanOrEqual(cap)
    expect(validateSendArgs(sends[0], { agentId: 'taskboard-dispatcher', maxSendBytes: cap })).not.toHaveProperty('error')
    const sent = JSON.parse(sends[0].body)
    expect(sent.input_preview).toBe(true)
    expect(sent.input[0].text).toContain('truncated for transport')
    expect(sent.input_ref.sha256).toBe(sha256Hex(prompt))
    expect(sent.input_ref.len).toBe(utf8ByteLength(prompt))
    expect(redis.store.get(sent.input_ref.result_ref)).toBe(prompt)
    expect(await resolveJobInput(redis, sent)).toBe(prompt)
    expect(redis.commands).toEqual(['SET'])
    for (const key of ['schema', 'job_id', 'thread_key', 'reply_to', 'task_id', 'agent_run_id', 'event_id', 'task_context', 'taskboard', 'sandbox', 'approval_policy', 'cwd', 'budget_policy', 'model', 'endpoint_id']) {
      expect(sent[key]).toEqual((job as any)[key])
    }
    expect(sends[0].thread).toBe(job.thread_key)
  })

  test('Redis failure is typed, sanitized, and blocks all A2A sends', async () => {
    const job = makeJob('secret-token-value' + 'x'.repeat(20_000))
    const calls: string[] = []
    const redis: BlobRedis = { async get() { return null }, async send() { throw new Error(exampleUrl('redis','user','secret-token-value','host') + ' failed') } }
    const sender = new A2ACodexJobSender({
      getMaxSendBytes: () => cap,
      async callTool(name: string) { calls.push(name); throw new Error('must not send') },
    } as any, { requirePresence: false, redis, delivery: 'launch' })
    expect(await sender.send('codex-gw', job)).toEqual({ ok: false, error: 'input_claimcheck_persist_failed' })
    expect(calls).toEqual([])
  })

  test('run-1245 transport failure shape records the exact typed preflight failure', async () => {
    const original = statusEvent()
    const event = statusEvent({ payload: {
      ...original.payload,
      task: { ...(original.payload as any).task, description: 'secret-token-value' + 'x'.repeat(25_000) },
    } })
    const updates: any[] = []
    const redis: BlobRedis = { async get() { return null }, async send() { throw new Error(exampleUrl('redis','user','secret-token-value','host') + ' failed') } }
    let sends = 0
    const sender = new A2ACodexJobSender({
      getMaxSendBytes: () => cap,
      async callTool() { sends++; throw new Error('must not publish') },
    } as any, { requirePresence: false, delivery: 'launch', redis })
    const result = await processTaskboardEvent(event, {
      sender,
      runs: {
        async createOrReuse() { return { id: 1245, status: 'queued' } },
        async update(_id, update) { updates.push(update) },
      },
    }, { defaultCwd: '/project/example-network' })
    expect(result).toMatchObject({ action: 'dispatch_failed', agent_run_id: 1245, error: 'input_claimcheck_persist_failed' })
    expect(updates.at(-1)).toEqual({
      status: 'preflight_failed', failure_class: 'input_claimcheck_persist_failed', failure_detail: 'input_claimcheck_persist_failed',
    })
    expect(JSON.stringify({ result, updates })).not.toContain('secret-token-value')
    expect(describeTaskboardMessageFailure(result.error, event)).not.toContain('secret-token-value')
    expect(sends).toBe(0)
  })

  test('a taskboard send with late Redis success deletes the unsent prompt', async () => {
    const original = statusEvent()
    const event = statusEvent({ payload: {
      ...original.payload,
      task: { ...(original.payload as any).task, description: 'private-task-prompt' + 'x'.repeat(25_000) },
    } })
    const updates: any[] = []
    const store = new Map<string, string>()
    const commands: string[] = []
    let finishSet!: () => void
    const pending = new Promise<void>((resolve) => { finishSet = resolve })
    let finishDelete!: () => void
    const deletion = new Promise<void>((resolve) => { finishDelete = resolve })
    const redis: BlobRedis = {
      async get(key) { return store.get(key) ?? null },
      async send(cmd, args) {
        commands.push(cmd)
        if (cmd === 'SET') { await pending; store.set(args[0]!, args[1]!); return 'OK' }
        if (cmd === 'DEL') { store.delete(args[0]!); finishDelete(); return 1 }
      },
    }
    let sends = 0
    const sender = new A2ACodexJobSender({
      getMaxSendBytes: () => cap,
      async callTool() { sends++; throw new Error('must not publish') },
    } as any, { requirePresence: false, redis })
    const result = await processTaskboardEvent(event, {
      sender,
      runs: {
        async createOrReuse() { return { id: 1245, status: 'queued' } },
        async update(_id, update) { updates.push(update) },
      },
    }, { defaultCwd: '/project/example-network' })
    expect(result).toMatchObject({ action: 'dispatch_failed', error: 'input_claimcheck_persist_failed' })
    expect(updates.at(-1)).toMatchObject({ status: 'preflight_failed', failure_class: 'input_claimcheck_persist_failed' })
    expect(commands).toEqual(['SET'])
    expect(sends).toBe(0)
    finishSet()
    await deletion
    expect(commands).toEqual(['SET', 'DEL'])
    expect(store.size).toBe(0)
    expect(JSON.stringify({ result, updates })).not.toContain('private-task-prompt')
  })

  test('launch path stores the full prompt before provisioning and sends one bounded worker job', async () => {
    const job = makeJob('x'.repeat(25_000))
    const redis = trackedInputBlobStore()
    const sends: any[] = []
    const sender = new A2ACodexJobSender({
      getMaxSendBytes: () => cap,
      async callTool(name: string, args: any) {
        if (name === 'a2a_send') {
          // The blob must exist before the launch request is published.
          if (sends.length === 0) expect(redis.store.size).toBe(1)
          sends.push(args)
          return toolResponse({ ok: true, id: sends.length === 1 ? 'launch-1' : 'job-1' })
        }
        if (name === 'a2a-inbox-messages' && args.action === 'wait') return toolResponse({ ok: true, messages: [{
          id: 'launch-reply', from: 'codex-gw', body: JSON.stringify({
            schema: 'a2a.launch.result.v1', status: 'launched', job_id: `launch-${job.job_id}`,
            parent_agent_id: 'codex-gw', agent_id: 'worker-1', cwd: '/workspace/worker-1', cwd_ref: 'cwd-worker-1',
          }),
        }] })
        if (name === 'a2a_peer_capabilities') return toolResponse(readyCapabilities('cwd-worker-1'))
        return toolResponse({ ok: true })
      },
    } as any, { delivery: 'launch', requirePresence: false, redis, replyTo: 'taskboard-dispatcher' })
    expect((await sender.send('codex-gw', job)).ok).toBe(true)
    expect(sends).toHaveLength(2)
    const worker = JSON.parse(sends[1].body)
    expect(Buffer.byteLength(sends[1].body, 'utf8')).toBeLessThanOrEqual(cap)
    expect(worker.cwd_ref).toBe('cwd-worker-1')
    expect(worker.cwd).toBeUndefined()
    expect(worker.launch_worktree).toBeUndefined()
    expect(worker.reply_to).toBe(job.reply_to)
    expect(worker.job_id).toBe(job.job_id)
    expect(worker.thread_key).toBe(job.thread_key)
    expect(worker.input_ref.len).toBe(25_000)
    expect(await resolveJobInput(redis, worker)).toBe(job.input[0]!.text)
    expect(redis.store.size).toBe(1)
    expect(redis.commands).toEqual(['SET'])
  })

  test('ref-only overflow fails before launch and removes the unused blob', async () => {
    const job = makeJob('x'.repeat(20_000))
    const redis = inputBlobStore()
    let calls = 0
    const sender = new A2ACodexJobSender({
      getMaxSendBytes: () => 400,
      async callTool() { calls++; throw new Error('must not launch') },
    } as any, { delivery: 'launch', requirePresence: false, redis })
    expect(await sender.send('codex-gw', job)).toEqual({ ok: false, error: 'input_claimcheck_ref_too_large' })
    expect(calls).toBe(0)
    expect(redis.store.size).toBe(0)
  })

  test('ref-only fit sends a marked empty-head preview within the cap', async () => {
    const prompt = 'x'.repeat(20_000)
    const job = makeJob(prompt)
    const redis = inputBlobStore()
    const fixedRef = { result_ref: BLOB_KEY_PREFIX + 'x'.repeat(36), sha256: '0'.repeat(64), len: prompt.length }
    const refOnly = { ...job, input: [{ type: 'text', text: `\n…[truncated for transport — full ${prompt.length}B via result_ref]` }], input_preview: true, input_ref: fixedRef }
    const exactCap = Buffer.byteLength(JSON.stringify(refOnly), 'utf8')
    let body = ''
    const sender = new A2ACodexJobSender({
      getMaxSendBytes: () => exactCap,
      async callTool(_name: string, args: any) { body = args.body; return toolResponse({ ok: true, id: 'ref-only' }) },
    } as any, { requirePresence: false, redis })
    expect((await sender.send('codex-gw', job)).ok).toBe(true)
    expect(Buffer.byteLength(body, 'utf8')).toBeLessThanOrEqual(exactCap)
    expect(JSON.parse(body).input[0].text).toBe(refOnly.input[0].text)
    expect(await resolveJobInput(redis, JSON.parse(body))).toBe(prompt)
  })

  test('receiver reports malformed or missing refs and cannot use their previews', async () => {
    const redis = inputBlobStore()
    const prompt = 'x'.repeat(20_000)
    const job = makeJob(prompt)
    const sender = new A2ACodexJobSender({
      getMaxSendBytes: () => cap,
      async callTool(_name: string, args: any) { (sender as any).sent = JSON.parse(args.body); return toolResponse({ ok: true, id: 'sent' }) },
    } as any, { requirePresence: false, redis })
    await sender.send('codex-gw', job)
    const sent = (sender as any).sent
    for (const input_ref of [
      { ...sent.input_ref, result_ref: '' },
      { ...sent.input_ref, len: undefined },
      { ...sent.input_ref, len: sent.input_ref.len + 1 },
      { ...sent.input_ref, sha256: '0'.repeat(64) },
      { ...sent.input_ref, result_ref: 'missing-key' },
    ]) {
      let miss = ''
      const recovered = await resolveJobInput(redis, { ...sent, input_ref }, (reason) => { miss = reason })
      expect(miss.length).toBeGreaterThan(0)
      expect(recovered).not.toBe(prompt)
    }
    let missing = ''
    await resolveJobInput(redis, { input: sent.input, input_preview: true }, (reason) => { missing = reason })
    expect(missing).toBe('missing_ref')
  })
})

describe('taskboard fenced write failures abort the dispatch (#11240 F4)', () => {
  test('a failing dispatching PATCH stops the dispatch instead of launching a worker', async () => {
    // Not swallowed: this is the first fenced write after the claim, so a failure means another
    // claimant owns the run. Launching anyway would put a worker on someone else's run.
    const sends: string[] = []
    const result = await processTaskboardEvent(statusEvent(), {
      sender: { async send(target: string) { sends.push(target); return { ok: true, id: 'm-1' } } },
      runs: {
        async createOrReuse() { return { id: 4242, status: 'queued', dispatch_claim_allowed: true } as any },
        async update() { throw new Error('agent_run_update_unfenced_refused') },
      },
    }, { defaultCwd: '/project/example-analysis' })
    expect(result).toMatchObject({
      action: 'dispatch_failed',
      agent_run_id: 4242,
      error: 'agent_run_claim_credentials_missing',
    })
    expect(sends).toEqual([])
  })

  test.each([
    ['agent_run_update_claim_unrecoverable', 'agent_run_claim_unrecoverable'],
    ['agent_run_update_failed:409', 'agent_run_claim_conflict'],
    ['agent_run_update_failed:503', 'agent_run_state_persist_failed'],
  ])('classifies %s as %s', async (thrown, expected) => {
    const sends: string[] = []
    const result = await processTaskboardEvent(statusEvent(), {
      sender: { async send(target: string) { sends.push(target); return { ok: true, id: 'm-1' } } },
      runs: {
        async createOrReuse() { return { id: 4242, status: 'queued' } as any },
        async update() { throw new Error(thrown) },
      },
    }, { defaultCwd: '/project/example-analysis' })
    expect(result).toMatchObject({ action: 'dispatch_failed', error: expected })
    expect(sends).toEqual([])
  })
})

/**
 * A scripted Taskboard that enforces the documented agent-run fencing contract:
 *
 * - a claim mints a token + fencing token and stamps them on the row;
 * - a PATCH of a fenced row is refused (409 stale_agent_run_claim) unless it carries the row's
 *   CURRENT token and fencing token;
 * - `claim/recover` re-grants write authority ONLY when the requester presents the full 4-field
 *   correlation tuple exactly as stored on the row, and rotates the fence.
 *
 * This is the contract that an oneshot run must satisfy to be settleable after a lease lapse or
 * a dispatcher restart: with a NULL `dispatch_message_id` on the row, recovery is impossible.
 */
function fencedTaskboard() {
  const row: Record<string, unknown> = {
    id: 4242,
    task_id: 10481,
    status: 'queued',
    session_id: null,
    dispatch_job_id: null,
    dispatch_thread_key: null,
    dispatch_message_id: null,
    dispatched_agent_id: null,
    failure_class: null,
    failure_detail: null,
    claim_owner_id: null,
    claim_token: null,
    claim_fencing_token: null,
    claim_lease_expires_at: null,
  }
  const comments: Array<{ taskId: number; content: string }> = []
  /** Every `${method} ${url}` this fake was asked to serve, so a test can see what was NOT called. */
  const calls: string[] = []
  /** Every claim token this fake has ever minted: the secrets a leak check looks for. */
  const tokens: string[] = []
  let tokenSeq = 0
  const issue = (claimantId: string) => {
    tokenSeq += 1
    row.claim_owner_id = claimantId
    row.claim_token = `fenced-claim-token-${tokenSeq}-min-length-32-xy`
    row.claim_fencing_token = tokenSeq
    row.claim_lease_expires_at = new Date(Date.now() + 600_000).toISOString()
    tokens.push(String(row.claim_token))
  }
  const json = (status: number, body: unknown) =>
    new Response(JSON.stringify(body), { status, headers: { 'Content-Type': 'application/json' } })
  const fetchImpl = (async (url: any, init?: any) => {
    const u = String(url)
    const method = String(init?.method ?? 'GET')
    calls.push(`${method} ${u}`)
    const body: Record<string, unknown> = init?.body ? JSON.parse(String(init.body)) : {}
    if (u.endsWith('/api/tasks/10481') && method === 'GET') return json(200, { id: 10481, is_blocked: false })
    if (u.endsWith('/api/agent-runs/claim') && method === 'POST') {
      if (row.claim_token != null) return json(409, { detail: 'agent_run_claim_conflict' })
      issue(String(body.claimant_id))
      row.dispatch_job_id = body.dispatch_job_id
      row.dispatch_thread_key = body.dispatch_thread_key
      return json(200, {
        contract_version: '1',
        run: { id: row.id, task_id: row.task_id, status: row.status, claim_owner_id: row.claim_owner_id, claim_fencing_token: row.claim_fencing_token, claim_lease_expires_at: row.claim_lease_expires_at },
        claim: { disposition: 'acquired', dispatch_allowed: true, lease_expires_at: row.claim_lease_expires_at, token: row.claim_token, fencing_token: row.claim_fencing_token },
      })
    }
    if (u.endsWith('/api/agent-runs/4242/claim/recover') && method === 'POST') {
      const tuple = ['dispatch_job_id', 'dispatch_thread_key', 'dispatch_message_id', 'dispatched_agent_id']
      const complete = tuple.every((field) => body[field] != null && body[field] === row[field])
      if (!complete || !['spawning', 'running'].includes(String(row.status))) {
        return json(409, { detail: 'agent_run_claim_recovery_refused' })
      }
      if (Date.parse(String(row.claim_lease_expires_at)) > Date.now()) return json(409,{detail:'agent_run_claim_live'})
      issue(String(body.claimant_id))
      return json(200, {
        contract_version: '1',
        run: { id: row.id, status: row.status, claim_owner_id: row.claim_owner_id, claim_fencing_token: row.claim_fencing_token, claim_lease_expires_at: row.claim_lease_expires_at },
        claim: { disposition: 'recovered', dispatch_allowed: false, lease_expires_at: row.claim_lease_expires_at, token: row.claim_token, fencing_token: row.claim_fencing_token },
      })
    }
    if (u.endsWith('/api/agent-runs/4242') && method === 'PATCH') {
      if (row.claim_token != null && (body.claim_token !== row.claim_token || body.claim_fencing_token !== row.claim_fencing_token)) {
        return json(409, { detail: 'stale_agent_run_claim' })
      }
      const { claim_token: _ct, claim_fencing_token: _cf, ...fields } = body
      const admitted = ['spawning', 'running']
      if (!admitted.includes(String(row.status)) && !admitted.includes(String(fields.status ?? row.status))
        && ['dispatch_message_id', 'dispatched_agent_id'].some((key) => key in fields || row[key] != null)) {
        return json(409, { detail: 'agent_run_admission_state_conflict' })
      }
      Object.assign(row, fields)
      return json(200, { id: row.id, status: row.status })
    }
    if (u.endsWith('/api/agent-runs/4242') && method === 'GET') return json(200, { ...row })
    if (u.startsWith('http://taskboard.local/api/agent-runs?') && method === 'GET') {
      const wanted = new URL(u).searchParams.get('status')
      return json(200, row.status === wanted ? [{ ...row }] : [])
    }
    const commentMatch = u.match(/\/api\/tasks\/(\d+)\/comments$/)
    if (commentMatch && method === 'POST') {
      comments.push({ taskId: Number(commentMatch[1]), content: String(body.content ?? '') })
      return json(201, { id: comments.length })
    }
    return json(500, { detail: `unexpected_request:${method} ${u}` })
  }) as typeof fetch
  return { row, comments, calls, tokens, fetchImpl }
}

/** The five commands the results consumer touches: read-group, ack, dedupe set. */
class MinimalStreamRedis {
  private delivered = 0
  private pending = new Map<string, string[]>()
  /** sorted-set key -> member -> score: the commented-result dedupe marker */
  private zsets = new Map<string, Map<string, number>>()
  private entries: Array<{ id: string; fields: string[] }> = []

  async send(cmd: string, args: Array<string | number>): Promise<any> {
    const t = (value: string | number): string => String(value)
    switch (cmd) {
      case 'XADD': {
        const id = `${1_700_000_000_000 + this.entries.length + 1}-1`
        this.entries.push({ id, fields: args.slice(2).map(t) })
        return id
      }
      case 'XGROUP':
        return 'OK'
      case 'XREADGROUP': {
        const argv = args.map(t)
        const streamsAt = argv.indexOf('STREAMS')
        const stream = argv[streamsAt + 1]!
        const from = argv[streamsAt + 2]!
        if (from === '0') {
          const mine = (this.pending.get(t(args[2]!)) ?? []).map((id) => this.entries.find((e) => e.id === id)).filter(Boolean)
          return mine.length ? [[stream, mine.map((e) => [e!.id, e!.fields])]] : null
        }
        const next = this.entries.slice(this.delivered)
        this.delivered += next.length
        if (!next.length) return null
        this.pending.set(t(args[2]!), [...(this.pending.get(t(args[2]!)) ?? []), ...next.map((e) => e.id)])
        return [[stream, next.map((e) => [e.id, e.fields])]]
      }
      case 'XACK':
        for (const [consumer, ids] of this.pending) {
          this.pending.set(consumer, ids.filter((id) => id !== t(args[2]!)))
        }
        return 1
      case 'ZADD': {
        // ZADD <key> <score> <member> — the dedupe marker is scored by comment time.
        const zset = this.zsets.setdefault(t(args[0]!), new Map())
        const added = zset.has(t(args[2]!)) ? 0 : 1
        zset.set(t(args[2]!), Number(args[1]!))
        return added
      }
      case 'ZSCORE': {
        const score = this.zsets.get(t(args[0]!))?.get(t(args[1]!))
        return score === undefined ? null : String(score)
      }
      case 'ZREMRANGEBYSCORE': {
        const zset = this.zsets.get(t(args[0]!))
        if (!zset) return 0
        const max = Number(args[2])
        let removed = 0
        for (const [member, score] of [...zset]) {
          if (score <= max) {
            zset.delete(member)
            removed += 1
          }
        }
        return removed
      }
      case 'EXPIRE':
        return 1
      default:
        throw new Error(`unsupported command ${cmd}`)
    }
  }

  pendingCount(stream: string, group: string): number {
    void stream
    void group
    return [...this.pending.values()].reduce((sum, ids) => sum + ids.length, 0)
  }
}

describe('taskboard HTTP timeout bound (#12024 CR)', () => {
  /** A fetch that simulates a black hole: it settles only via the caller's abort signal. */
  function blackholeFetch(signals: Array<AbortSignal | undefined>) {
    return (async (url: any, init: any) => {
      signals.push(init?.signal)
      if (init?.signal instanceof AbortSignal && !init.signal.aborted) {
        await new Promise<void>((_, reject) => {
          const reason = init.signal.reason
          const name = reason instanceof Error ? reason.name : 'AbortError'
          init.signal.addEventListener('abort', () => reject(new Error(`aborted: ${name}`)), { once: true })
        })
      }
      return new Promise<Response>(() => {})
    }) as typeof fetch
  }

  test('a black-holed comment POST fails fast instead of hanging the caller', async () => {
    const signals: Array<AbortSignal | undefined> = []
    const originalFetch = globalThis.fetch
    globalThis.fetch = blackholeFetch(signals)
    try {
      const store = new TaskboardHttpRunStore('http://taskboard.local', null, {}, '', 'claimant-timeout', 200)
      const started = Date.now()
      const outcome = await Promise.race([
        store.postComment(10481, 'taskboard-dispatcher', 'hello')
          .then(() => 'resolved', (e) => `rejected:${e instanceof Error ? e.message : String(e)}`),
        new Promise((resolve) => setTimeout(() => resolve('HUNG'), 3_000)),
      ])
      const elapsed = Date.now() - started
      // The request must have carried an abort signal... (without one, a black hole is a hang)
      expect(signals).toHaveLength(1)
      expect(signals[0]).toBeInstanceOf(AbortSignal)
      // ...and the black hole must be broken by it: the call fails inside the deadline, so the
      // results loop and its 30s sweep keep running instead of freezing on this one entry.
      expect(outcome).toMatch(/^rejected:/)
      expect(elapsed).toBeLessThan(3_000)
    } finally {
      globalThis.fetch = originalFetch
    }
  })

  test('the settlement read path is bounded the same way', async () => {
    const signals: Array<AbortSignal | undefined> = []
    const originalFetch = globalThis.fetch
    globalThis.fetch = blackholeFetch(signals)
    try {
      const store = new TaskboardHttpRunStore('http://taskboard.local', null, {}, '', 'claimant-timeout', 200)
      const started = Date.now()
      const outcome = await Promise.race([
        store.findByTask(10481).then(() => 'resolved', () => 'rejected'),
        new Promise((resolve) => setTimeout(() => resolve('HUNG'), 3_000)),
      ])
      expect(signals.length).toBeGreaterThanOrEqual(1)
      expect(signals.every((s) => s instanceof AbortSignal)).toBe(true)
      expect(outcome).toBe('rejected')
      expect(Date.now() - started).toBeLessThan(3_000)
    } finally {
      globalThis.fetch = originalFetch
    }
  })
})

describe('oneshot-queue delivery (#12024)', () => {
  const spec = buildOneshotIntakeSpec({
    taskId: 10481,
    repo: 'example-team/example-analysis',
    base: 'release-01.09.26a',
    branch: 'feat/10481-improve-mlb-top1-model-selection',
    prompt: 'Build it.',
    endpoint: 'east',
    priority: 50,
  })

  function intakeRuns(opts: { comments?: Array<{ taskId: number; agent: string; content: string }>; updates?: any[] } = {}) {
    const comments = opts.comments ?? []
    const updates = opts.updates ?? []
    return {
      async createOrReuse() { return { id: 4242, status: 'queued', dispatch_claim_allowed: true } as any },
      async update(runId: number, update: Record<string, unknown>) { updates.push({ runId, update }) },
      async postComment(taskId: number, agent: string, content: string) { comments.push({ taskId, agent, content }) },
    }
  }

  test('In Progress enqueues one intake and comments the intake id instead of launching a worker', async () => {
    await withEnv({ TASKBOARD_DISPATCH_DELIVERY: 'oneshot-queue' }, async () => {
      const sends: string[] = []
      const updates: any[] = []
      const comments: Array<{ taskId: number; agent: string; content: string }> = []
      const marked: string[] = []
      const submitted: any[] = []

      const result = await processTaskboardEvent(statusEvent(), {
        sender: { async send(target: string) { sends.push(target); return { ok: true, id: 'm-1' } } },
        runs: intakeRuns({ comments, updates }),
        idempotency: { has: () => false, mark: (key: string) => { marked.push(key) } },
        oneshot: {
          async submit(request) {
            submitted.push(request)
            return { ok: true as const, id: '1700000000000-1', duplicate: false, spec }
          },
        },
      })

      expect(result).toMatchObject({ action: 'sent', message_id: '1700000000000-1', agent_run_id: 4242, dispatch_admitted: true })
      expect(sends).toEqual([])
      expect(submitted[0]).toMatchObject({ taskId: 10481, projectId: 2, epicId: 10021, title: 'Improve MLB top1 model selection' })
      expect(submitted[0].task.epic_id).toBeUndefined()
      expect(comments).toHaveLength(1)
      expect(comments[0]!.taskId).toBe(10481)
      expect(comments[0]!.agent).toBe('taskboard-dispatcher')
      expect(comments[0]!.content).toContain('1700000000000-1')
      expect(comments[0]!.content).toContain('release-01.09.26a')
      // The run is only moved to `spawning` after the comment landed, and carries the intake id.
      expect(updates.map((entry) => entry.update.status)).toEqual(['dispatching', 'spawning'])
      expect(updates[1]!.update.session_id).toBe('1700000000000-1')
      expect(marked).toEqual(['tb-evt-10481-12'])
    })
  })

  test('intake comments reread the live PR-target rendering budget on every dispatch', async () => {
    await withEnv({ TASKBOARD_DISPATCH_DELIVERY: 'oneshot-queue' }, async () => {
      let outputChars = 20
      let reads = 0
      const comments: Array<{ taskId: number; agent: string; content: string }> = []
      const prBase = 'feat/10481-' + 'title'.repeat(45)
      const deps = {
        sender: { async send() { throw new Error('fixture must use the queue') } },
        runs: intakeRuns({ comments }),
        oneshotRuntimeConfig: { async config() {
          reads += 1
          return { found: true, stale: false, fallback: false, migration_mode: 'store',
            value: { input_chars: 2000, input_chars_max: 16000, retry_batch_size_max: 16, output_chars: outputChars, retry_batch_size: 16, delivery_ttl_sec: 60 },
          } as never
        } },
        oneshot: { async submit() {
          return { ok: true as const, id: '1700000000000-1', duplicate: false, spec: { ...spec, pr_base: prBase } }
        } },
      }
      expect((await processTaskboardEvent(statusEvent(), deps)).action).toBe('sent')
      expect(comments[0].content).toContain(`PR target: \`${prBase.slice(0, 19)}…\``)
      outputChars = 500
      expect((await processTaskboardEvent(statusEvent(), deps)).action).toBe('sent')
      expect(comments[1].content).toContain(`PR target: \`${prBase}\``)
      expect(reads).toBe(2)
    })
  })

  test('the oneshot spawning PATCH writes the full claim-recovery tuple', async () => {
    await withEnv({ TASKBOARD_DISPATCH_DELIVERY: 'oneshot-queue' }, async () => {
      const updates: any[] = []
      const result = await processTaskboardEvent(statusEvent(), {
        sender: { async send() { throw new Error('must not send') } },
        runs: intakeRuns({ updates }),
        oneshot: { async submit() { return { ok: true as const, id: '1700000000000-1', duplicate: false, spec } } },
      })
      expect(result).toMatchObject({ action: 'sent' })
      const spawning = updates.find((entry) => entry.update.status === 'spawning')
      expect(spawning).toBeTruthy()
      // `claim/recover` demands the FULL 4-field correlation tuple. A NULL dispatch_message_id
      // makes the run unfenceable once the 600s claim lease lapses or the dispatcher restarts,
      // and no one-shot result can ever settle it.
      expect(spawning!.update).toMatchObject({
        session_id: '1700000000000-1',
        dispatch_job_id: 'tb-10481-12',
        dispatch_thread_key: 'taskboard:task:10481:run:12',
        dispatch_message_id: '1700000000000-1',
        dispatched_agent_id: 'oneshot-queue:east',
      })
    })
  })

  test('a failed one-shot run-row PATCH is logged and retried, never swallowed', async () => {
    await withEnv({ TASKBOARD_DISPATCH_DELIVERY: 'oneshot-queue' }, async () => {
      const logs: string[] = []
      const spawningAttempts: number[] = []
      const runs = {
        async createOrReuse() { return { id: 4242, status: 'queued', dispatch_claim_allowed: true } as any },
        async update(runId: number, update: Record<string, unknown>) {
          if (update.status === 'spawning') {
            spawningAttempts.push(runId)
            // A taskboard 5xx: the row stays on `dispatching` and nothing may be silent about it.
            throw new Error('agent_run_update_failed:502')
          }
        },
        async postComment() {},
      }
      const result = await processTaskboardEvent(statusEvent(), {
        sender: { async send() { throw new Error('must not send') } },
        runs,
        oneshot: { async submit() { return { ok: true as const, id: '1700000000000-1', duplicate: false, spec } } },
        log: (message: string) => { logs.push(message) },
      })
      // The event remains retryable until the admitted intake is bound to its fenced run.
      expect(result).toMatchObject({ action: 'dispatch_failed', error: 'oneshot_admission_persist_failed' })
      // The row update burned its whole attempt budget...
      expect(spawningAttempts).toEqual([4242, 4242, 4242])
      // ...and every failure was logged with the row and ticket ids, so the orphan row is
      // diagnosable instead of invisible.
      const retrying = logs.filter((l) => l.includes('oneshot_run_row_update_retrying'))
      expect(retrying).toHaveLength(2)
      const failed = logs.filter((l) => l.includes('oneshot_run_row_update_failed'))
      expect(failed).toHaveLength(1)
      expect(failed[0]).toContain('run=4242')
      expect(failed[0]).toContain('task=10481')
      expect(failed[0]).toContain('kind=spawning')
      expect(failed[0]).toContain('agent_run_state_persist_failed')
    })
  })

  test('an uncertain intake response retains its event without claiming terminal preflight failure', async () => {
    await withEnv({TASKBOARD_DISPATCH_DELIVERY:'oneshot-queue'},async()=>{
      const updates:any[]=[],comments:any[]=[],marked:string[]=[]
      const result=await processTaskboardEvent(statusEvent(),{
        sender:{async send(){throw Error('unexpected')}},
        runs:intakeRuns({updates,comments}),
        oneshot:{async submit(){return {ok:false as const,error:'oneshot_intake_push_failed'}}},
        idempotency:{async has(){return false},async mark(k){marked.push(k)}},
      })
      expect(result).toMatchObject({action:'dispatch_failed',error:'oneshot_intake_push_failed'})
      expect(updates.map(x=>x.update.status)).toEqual(['dispatching'])
      expect(comments).toEqual([]);expect(marked).toEqual([])
    })
  })

  test('an accepted managed intake keeps its comment body and operation identity on admission retry',async()=>{
    await withEnv({TASKBOARD_DISPATCH_DELIVERY:'oneshot-queue'},async()=>{
      let first=true,runStatus='queued';const comments:Array<{content:string;operation?:string}>=[]
      const accepted={...spec,thread_key:'taskboard:10481:tb-evt-10481-12'}
      const deps={sender:{async send(){throw Error('unexpected')}},
        runs:{async createOrReuse(){return {id:4242,status:runStatus,dispatch_claim_allowed:true} as any},
          async update(_id:number,fields:Record<string,unknown>){if(fields.status==='spawning'&&first)throw Error('agent_run_update_failed:503');runStatus=String(fields.status)},
          async postComment(_t:number,_a:string,content:string,_delivery?:string,operation?:string){comments.push({content,operation})}},
        oneshot:{async submit(){return {ok:true as const,id:'1700000000000-1',duplicate:!first,spec:accepted}}}}
      expect((await processTaskboardEvent(statusEvent(),deps)).action).toBe('dispatch_failed')
      first=false
      expect((await processTaskboardEvent(statusEvent(),deps)).action).toBe('sent')
      expect(comments[0]).toEqual(comments[1])
      expect(comments[0]?.operation).toMatch(/^oneshot-intake:.+:1700000000000-1$/)
    })
  })

  test('a failed preflight record is logged, so a silent orphan row cannot hide', async () => {
    await withEnv({ TASKBOARD_DISPATCH_DELIVERY: 'oneshot-queue' }, async () => {
      const logs: string[] = []
      const updates: any[] = []
      const runs = {
        async createOrReuse() { return { id: 4242, status: 'queued', dispatch_claim_allowed: true } as any },
        async update(runId: number, update: Record<string, unknown>) {
          if (update.status === 'preflight_failed') throw new Error('agent_run_update_failed:503')
          updates.push({ runId, update })
        },
        async postComment() {},
      }
      const result = await processTaskboardEvent(statusEvent(), {
        sender: { async send() { throw new Error('must not send') } },
        runs,
        oneshot: { async submit() { return { ok: false as const, error: 'oneshot_intake_failed' } } },
        log: (message: string) => { logs.push(message) },
      })
      expect(result).toMatchObject({ action: 'dispatch_failed', error: 'oneshot_intake_failed' })
      const failed = logs.filter((l) => l.includes('oneshot_run_row_update_failed'))
      expect(failed).toHaveLength(1)
      expect(failed[0]).toContain('run=4242')
      expect(failed[0]).toContain('task=10481')
      expect(failed[0]).toContain('kind=preflight_failed')
    })
  })

  test('a one-shot run settles after a dispatcher restart, through claim recovery', async () => {
    await withEnv({ TASKBOARD_DISPATCH_DELIVERY: 'oneshot-queue' }, async () => {
      const { row, comments, fetchImpl } = fencedTaskboard()
      const originalFetch = globalThis.fetch
      globalThis.fetch = fetchImpl
      try {
        // Process 1: claim, comment the intake, move the run to `spawning`.
        const storeA = new TaskboardHttpRunStore('http://taskboard.local', 'dispatcher-token', {}, '', 'claimant-A')
        const result = await processTaskboardEvent(statusEvent(), {
          sender: { async send() { throw new Error('must not send') } },
          runs: storeA,
          oneshot: { async submit() { return { ok: true as const, id: '1700000000000-1', duplicate: false, spec } } },
        })
        expect(result).toMatchObject({ action: 'sent', message_id: '1700000000000-1' })
        expect(String(row.status)).toBe('spawning')
        expect(comments).toHaveLength(1)
        row.claim_lease_expires_at = new Date(Date.now()-1).toISOString()

        // Process 2: a restart. The in-process credential map is empty, so the only write path
        // is claim/recover, which demands the 4-field tuple the spawning PATCH must have stored.
        const storeB = new TaskboardHttpRunStore('http://taskboard.local', 'dispatcher-token', {}, '', 'claimant-B')
        const redis = new FakeStreamRedis()
        const settleComments: string[] = []
        const consumer = new OneshotResultsConsumer({
          redis, consumer: 'restart-settle-test', pollMs: 5,
          postComment: async (taskId, agent, content) => { settleComments.push(content) },
          settleRun: async ({ taskId }) => {
            const run = await storeB.findByTask(taskId)
            if (run?.id != null) await storeB.update(run.id, { status: 'succeeded', failure_class: null, failure_detail: null })
          },
        })
        await consumer.ensureGroup()
        const pairs = Object.entries({
          id: 'job-10481-12', status: 'done', exit: '0', idempotency_key: 'taskboard:10481', requester: 'taskboard-dispatcher',
        }).flatMap(([name, value]) => [name, value])
        await redis.send('XADD', [ONESHOT_RESULTS_STREAM, '*', ...pairs])

        const outcomes = await consumer.pollOnce()
        // Before the fix the tuple is incomplete, recovery is refused, the settle throws, the
        // result is never commented and never ACKed, and the row stays `spawning` forever.
        expect(outcomes).toEqual([{ action: 'commented', id: 'job-10481-12', taskId: 10481, finalNotice: true }])
        expect(settleComments).toHaveLength(1)
        expect(String(row.status)).toBe('succeeded')
        expect(redis.pendingCount(ONESHOT_RESULTS_STREAM, ONESHOT_RESULTS_GROUP)).toBe(0)
      } finally {
        globalThis.fetch = originalFetch
      }
    })
  })

  test('a re-move to In Progress produces exactly one intake entry end to end', async () => {
    await withEnv({ TASKBOARD_DISPATCH_DELIVERY: 'oneshot-queue' }, async () => {
      const pushed: string[] = []
      const redis = {
        async send(cmd: string, args: Array<string | number>) {
          if (cmd !== 'XADD') throw new Error(`unsupported command ${cmd}`)
          pushed.push(String(args[3]))
          return `${pushed.length}-0`
        },
      }
      const client = new OneshotIntakeClient({
        redis,
        branchLister: async () => ({ ok: true, branches: ['main', 'release-01.08.30e', 'release-01.09.26a'] }),
        repoResolver: async () => ({
          ok: true,
          project_id: 2,
          launch_worktree: 'http://forgejo.local/example-team/example-analysis.git@main',
          source: 'project-git-url',
        }),
        env: {},
      })
      const comments: Array<{ taskId: number; agent: string; content: string }> = []
      const deps = {
        sender: { async send() { throw new Error('the queue owns the build, not the sender') } },
        runs: intakeRuns({ comments }),
        oneshot: client,
      }

      const first = await processTaskboardEvent(statusEvent(), deps)
      // A second, distinct event for the same ticket: a re-move, or a redelivery with a new id.
      const second = await processTaskboardEvent(statusEvent({
        event_id: 'tb-evt-10481-13',
        idempotency: { task_id: 10481, fire_generation: 13, event_id: 'tb-evt-10481-13' },
      }), deps)

      expect(first).toMatchObject({ action: 'sent' })
      expect(second).toMatchObject({ action: 'sent' })
      expect(pushed).toHaveLength(1)
      expect(JSON.parse(pushed[0]!)).toMatchObject({
        kind: 'build',
        role: 'developer',
        repo: 'example-team/example-analysis',
        base: 'release-01.09.26a',
        branch: 'feat/10481-improve-mlb-top1-model-selection',
        endpoint: 'east',
        task: '10481',
        requester: 'taskboard-dispatcher',
        idempotency_key: 'taskboard:10481',
      })
      // The second comment says "already queued" and repeats the ORIGINAL intake id.
      expect(comments).toHaveLength(2)
      expect(comments[1]!.content).toContain('already queued')
      expect(comments[1]!.content).toContain('1-0')
    })
  })

  // #12024 r8 SA finding: the intake path armed the await watchdog on EVERY In-Progress event and
  // the registration was a plain ZADD, so a redelivery of a ticket whose build was never re-queued
  // deferred the "dispatched but never answered" bound by the full 510 minutes each time, with no
  // ceiling. These two drive the real dispatcher path, not the watchdog in isolation.
  function intakeHarness(clock: { now: number } = { now: 1_700_000_000_000 }, shared?: FakeStreamRedis) {
    const redis = shared ?? new FakeStreamRedis()
    const comments: Array<{ taskId: number; agent: string; content: string }> = []
    const client = new OneshotIntakeClient({
      redis,
      branchLister: async () => ({ ok: true, branches: ['main', 'release-01.08.30e', 'release-01.09.26a'] }),
      repoResolver: async () => ({
        ok: true,
        project_id: 2,
        launch_worktree: 'http://forgejo.local/example-team/example-analysis.git@main',
        source: 'project-git-url',
      }),
      env: {},
    })
    const watchdog = new OneshotAwaitWatchdog({ redis, now: () => clock.now, onTimeout: async () => {} })
    const deps = {
      sender: { async send() { throw new Error('the queue owns the build, not the sender') } },
      runs: intakeRuns({ comments }),
      oneshot: client,
      oneshotAwait: {
        track: (input: {
          taskId: number
          intakeEntryId?: string | null
          dispatchedAt?: number
          newBuild?: boolean
        }) => watchdog.track(input),
      },
    }
    return { redis, client, comments, deps, clock }
  }

  const AWAIT_KEY = oneshotAwaitKey(ONESHOT_RESULTS_GROUP)
  const REARM_EVENT = {
    event_id: 'tb-evt-10481-13',
    idempotency: { task_id: 10481, fire_generation: 13, event_id: 'tb-evt-10481-13' },
  }

  test('a duplicate In-Progress event never moves the await deadline', async () => {
    await withEnv({ TASKBOARD_DISPATCH_DELIVERY: 'oneshot-queue' }, async () => {
      const clock = { now: 1_700_000_000_000 }
      const { redis, comments, deps } = intakeHarness(clock)
      await processTaskboardEvent(statusEvent(), deps)
      const armed = redis.zMembers(AWAIT_KEY)
      expect(armed).toEqual([['taskboard:10481:1700000000001-1', clock.now + ONESHOT_ANSWER_TIMEOUT_MS_DEFAULT]])

      // A second, distinct event for the same ticket while the first build is still unresolved:
      // the ledger collapses it to a duplicate, so nothing is queued and the bound stays where the
      // first dispatch put it. The clock moves first — a duplicate that re-registered at the same
      // instant would prove nothing about which score the dispatcher asked for.
      clock.now += 60_000
      await processTaskboardEvent(statusEvent(REARM_EVENT), deps)
      expect(redis.intakeSpecs()).toHaveLength(1)
      expect(comments).toHaveLength(2)
      expect(redis.zMembers(AWAIT_KEY)).toEqual(armed)
    })
  })

  test('the re-move that arms a new build re-arms the await deadline with it', async () => {
    await withEnv({ TASKBOARD_DISPATCH_DELIVERY: 'oneshot-queue' }, async () => {
      const clock = { now: 1_700_000_000_000 }
      const first = intakeHarness(clock)
      await processTaskboardEvent(statusEvent(), first.deps)

      // The dispatcher that dispatched is gone: its in-memory intake ledger died with it, so the
      // re-move really does push a second build while the FIRST episode's deadline is still on the
      // bus. That is the case where "never overwrite" would strand the new build on a stale bound.
      clock.now += 60 * 60_000
      const again = intakeHarness(clock, first.redis)
      await processTaskboardEvent(statusEvent(REARM_EVENT), again.deps)
      expect(first.redis.intakeSpecs()).toHaveLength(2)
      // The member names the NEW intake entry id, and the first generation's member is gone: a new
      // build retires the await of the build it replaced (#12024 r9 generation scope).
      expect(first.redis.zMembers(AWAIT_KEY)).toEqual([['taskboard:10481:1700000000002-1', clock.now + ONESHOT_ANSWER_TIMEOUT_MS_DEFAULT]])
    })
  })

  test('an unresolved base fails closed without touching the queue', async () => {
    await withEnv({ TASKBOARD_DISPATCH_DELIVERY: 'oneshot-queue' }, async () => {
      const pushed: string[] = []
      const redis = { async send(cmd: string, args: Array<string | number>) { pushed.push(String(args[3])); return '1-0' } }
      const updates: any[] = []
      const result = await processTaskboardEvent(statusEvent(), {
        sender: { async send() { throw new Error('must not send') } },
        runs: intakeRuns({ updates }),
        oneshot: new OneshotIntakeClient({
          redis,
          branchLister: async () => ({ ok: true, branches: ['main', 'develop'] }),
          repoResolver: async () => ({ ok: true, project_id: 2, launch_worktree: 'http://forgejo.local/org/repo.git@main', source: 'project-git-url' }),
          env: {},
        }),
      })
      expect(result).toMatchObject({ action: 'dispatch_failed', error: 'oneshot_base_unresolved' })
      expect(pushed).toEqual([])
      expect(updates[1]!.update).toMatchObject({ status: 'preflight_failed', failure_class: 'oneshot_base_unresolved' })
    })
  })

  test('a missing intake client is a loud misconfiguration, never a silent observe', async () => {
    await withEnv({ TASKBOARD_DISPATCH_DELIVERY: 'oneshot-queue' }, async () => {
      const sends: string[] = []
      const result = await processTaskboardEvent(statusEvent(), {
        sender: { async send(target: string) { sends.push(target); return { ok: true, id: 'm-1' } } },
        runs: intakeRuns(),
      })
      expect(result).toMatchObject({ action: 'dispatch_failed', error: 'oneshot_intake_unconfigured' })
      expect(sends).toEqual([])
    })
  })

  test('a fail-closed preflight failure comments the named error and the operator remedy', async () => {
    await withEnv({ TASKBOARD_DISPATCH_DELIVERY: 'oneshot-queue' }, async () => {
      const pushed: string[] = []
      const comments: Array<{ taskId: number; agent: string; content: string }> = []
      const updates: any[] = []
      const result = await processTaskboardEvent(statusEvent(), {
        sender: { async send() { throw new Error('must not send') } },
        runs: intakeRuns({ comments, updates }),
        oneshot: new OneshotIntakeClient({
          redis: { async send(cmd: string) { pushed.push(cmd); return '1-0' } },
          branchLister: async () => ({ ok: true, branches: ['main', 'develop'] }),
          repoResolver: async () => ({ ok: true, project_id: 2, launch_worktree: 'http://forgejo.local/org/repo.git@main', source: 'project-git-url' }),
          env: {},
        }),
      })
      expect(result).toMatchObject({ action: 'dispatch_failed', error: 'oneshot_base_unresolved' })
      // Nothing reached the queue, so the ticket itself must say why.
      expect(pushed).toEqual([])
      expect(comments).toHaveLength(1)
      expect(comments[0]!.taskId).toBe(10481)
      expect(comments[0]!.agent).toBe('taskboard-dispatcher')
      expect(comments[0]!.content).toContain('oneshot_base_unresolved')
      expect(comments[0]!.content).toContain('TASKBOARD_DISPATCH_PROJECT_BASE_MAP')
      expect(updates.map((entry) => entry.update.status)).toEqual(['dispatching', 'preflight_failed'])
      expect(updates[1]!.update).toMatchObject({ failure_class: 'oneshot_base_unresolved' })
    })
  })

  test('an unpinnable previous build blocks redispatch and comments its refusal reason', async () => {
    await withEnv({ TASKBOARD_DISPATCH_DELIVERY: 'oneshot-queue' }, async () => {
      const comments: Array<{ taskId: number; agent: string; content: string }> = []
      const pushed: string[] = []
      const result = await processTaskboardEvent(statusEvent(), {
        sender: { async send() { throw new Error('must not send') } },
        runs: intakeRuns({ comments }),
        oneshot: new OneshotIntakeClient({
          redis: { async send(cmd: string) { pushed.push(cmd); return '1-0' } },
          branchLister: async () => ({ ok: true, branches: ['release-01.09.26a', 'feat/10481-improve-mlb-top1-model-selection'] }),
          repoResolver: async () => ({ ok: true, project_id: 2, launch_worktree: 'http://forgejo.local/org/repo.git@main', source: 'project-git-url' }),
          env: {},
        }),
      })
      expect(result).toMatchObject({ action: 'dispatch_failed', error: 'oneshot_previous_head_unresolved' })
      expect(pushed).toEqual([])
      expect(comments).toHaveLength(1)
      expect(comments[0]!.content).toContain('oneshot_previous_head_unresolved')
      expect(comments[0]!.content).toContain('Preserve published branches')
    })
  })

  test('an unresolvable repo fails closed and the comment names the failure', async () => {
    await withEnv({ TASKBOARD_DISPATCH_DELIVERY: 'oneshot-queue' }, async () => {
      const comments: Array<{ taskId: number; agent: string; content: string }> = []
      const result = await processTaskboardEvent(statusEvent(), {
        sender: { async send() { throw new Error('must not send') } },
        runs: intakeRuns({ comments }),
        oneshot: new OneshotIntakeClient({
          redis: { async send() { throw new Error('must not push') } },
          branchLister: async () => ({ ok: true, branches: ['release-01.09.26a'] }),
          repoResolver: async () => ({ ok: false, project_id: 2, error: 'repo_unavailable_for_worker' }) as any,
          env: {},
        }),
      })
      expect(result).toMatchObject({ action: 'dispatch_failed', error: 'oneshot_repo_resolution_failed' })
      expect(comments).toHaveLength(1)
      expect(comments[0]!.content).toContain('oneshot_repo_resolution_failed')
    })
  })

  test('a redelivered preflight failure does not comment twice when the run row already records it', async () => {
    await withEnv({ TASKBOARD_DISPATCH_DELIVERY: 'oneshot-queue' }, async () => {
      const comments: Array<{ taskId: number; agent: string; content: string }> = []
      const runs = {
        // The run row from the first delivery: the failure is already recorded on it.
        async createOrReuse() { return { id: 4242, status: 'preflight_failed', failure_class: 'oneshot_base_unresolved', dispatch_claim_allowed: true } as any },
        async update(runId: number, update: Record<string, unknown>) { void runId; void update },
        async postComment(taskId: number, agent: string, content: string) { comments.push({ taskId, agent, content }) },
      }
      const result = await processTaskboardEvent(statusEvent(), {
        sender: { async send() { throw new Error('must not send') } },
        runs,
        oneshot: new OneshotIntakeClient({
          redis: { async send() { throw new Error('must not push') } },
          branchLister: async () => ({ ok: true, branches: ['main', 'develop'] }),
          repoResolver: async () => ({ ok: true, project_id: 2, launch_worktree: 'http://forgejo.local/org/repo.git@main', source: 'project-git-url' }),
          env: {},
        }),
      })
      expect(result).toMatchObject({ action: 'dispatch_failed', error: 'oneshot_base_unresolved' })
      expect(comments).toEqual([])
    })
  })

  test('a failed fail-closed comment leaves the run row retryable', async () => {
    await withEnv({ TASKBOARD_DISPATCH_DELIVERY: 'oneshot-queue' }, async () => {
      const updates: any[] = []
      const runs = {
        async createOrReuse() { return { id: 4242, status: 'queued', dispatch_claim_allowed: true } as any },
        async update(runId: number, update: Record<string, unknown>) { updates.push({ runId, update }) },
        async postComment() { throw new Error('taskboard comment down') },
      }
      const result = await processTaskboardEvent(statusEvent(), {
        sender: { async send() { throw new Error('must not send') } },
        runs,
        oneshot: new OneshotIntakeClient({
          redis: { async send() { throw new Error('must not push') } },
          branchLister: async () => ({ ok: true, branches: ['main', 'develop'] }),
          repoResolver: async () => ({ ok: true, project_id: 2, launch_worktree: 'http://forgejo.local/org/repo.git@main', source: 'project-git-url' }),
          env: {},
        }),
      })
      expect(result).toMatchObject({ action: 'dispatch_failed', error: 'oneshot_base_unresolved' })
      // The run row must not carry preflight_failed, or the redelivery would be silenced by the
      // already-recorded guard and the ticket would never learn why the dispatch stopped.
      expect(updates.map((entry) => entry.update.status)).toEqual(['dispatching'])
    })
  })

  test('a one-shot dispatch is never registered as a pending A2A reply', () => {
    expect(pendingJobForSentResult(statusEvent(), {
      action: 'sent', event_id: 'tb-evt-10481-12', target: 'codex-gw-pm', job_id: 'job-x', message_id: '1700-1', delivery: 'oneshot-queue',
    })).toBeNull()
    expect(pendingJobForSentResult(statusEvent(), {
      action: 'sent', event_id: 'tb-evt-10481-12', target: 'codex-gw-pm', job_id: 'job-x', message_id: 'm-1',
    })).toMatchObject({ corr: 'm-1', job_id: 'job-x', event_id: 'tb-evt-10481-12' })
    expect(pendingJobForSentResult(statusEvent(), { action: 'ignored', reason: 'duplicate', event_id: 'tb-evt-10481-12' })).toBeNull()
    expect(pendingJobForSentResult(statusEvent(), { action: 'dispatch_failed', event_id: 'tb-evt-10481-12', target: 'codex-gw-pm', job_id: 'job-x', error: 'x' })).toBeNull()
  })

  test('launch delivery still sends the Codex job and never touches the intake', async () => {
    await withEnv({ TASKBOARD_DISPATCH_DELIVERY: 'launch' }, async () => {
      const sends: string[] = []
      let intakeCalls = 0
      const result = await processTaskboardEvent(statusEvent(), {
        sender: { async send(target: string) { sends.push(target); return { ok: true, id: 'm-1' } } },
        runs: intakeRuns(),
        oneshot: { async submit() { intakeCalls += 1; return { ok: false as const, error: 'must not be called' } } },
      }, { defaultCwd: '/project/example-analysis' })
      expect(result).toMatchObject({ action: 'sent', message_id: 'm-1' })
      expect(sends).toEqual(['codex-gw-pm'])
      expect(intakeCalls).toBe(0)
    })
  })

  test('a review request under oneshot-queue still goes through the launch broker', async () => {
    await withEnv({
      TASKBOARD_DISPATCH_DELIVERY: 'oneshot-queue',
      TASKBOARD_DISPATCH_REVIEW_AGENT_ID_CODE_REVIEWER: 'agent-code-reviewer',
      TASKBOARD_DISPATCH_LAUNCH_REVIEW_REQUESTS: '1',
      TASKBOARD_DISPATCH_LAUNCH_WORKTREE: '1',
      TASKBOARD_DISPATCH_LAUNCH_BASE_REF: 'origin/main',
    }, async () => {
      const route = routeTaskboardEvent(reviewRequestEvent())
      if (route.action !== 'dispatch') throw new Error('expected dispatch route')
      const job = buildCodexJobRequest(route.dispatch, { launchWorktree: `https://forge.test/org/review-repo.git@${(route.dispatch.event.payload as any).review_request.commit_sha}` })
      const bodies: Record<string, unknown>[] = []
      const sender = new A2ACodexJobSender({
        async callTool(name: string, args: Record<string, unknown>) {
          if (name === 'a2a_send') {
            bodies.push(JSON.parse(String(args.body)))
            // The launch request is the whole point of the assertion; the poll that follows would
            // wait out the launch timeout on a fake that never provisions a worker.
            throw new Error('stop-after-launch-request')
          }
          return toolResponse({ ok: true })
        },
      } as any, { requirePresence: false })

      await sender.send('codex-gw', job)
      expect(bodies).toHaveLength(1)
      expect(bodies[0]).toMatchObject({ schema: 'a2a.launch.request.v1' })
    })
  })
})

describe('one-shot run settle after a dispatcher restart (#12109)', () => {
  const QUEUE_ENV: Record<string, string | undefined> = {
    TASKBOARD_DISPATCH_ONESHOT_REDIS_URL: 'redis://192.0.2.45:16379',
    TASKBOARD_DISPATCH_PROJECT_BASE_MAP: '7=release-01.09.26a',
  }
  const spec = buildOneshotIntakeSpec({
    taskId: 10481,
    repo: 'example-team/example-analysis',
    base: 'release-01.09.26a',
    branch: 'feat/10481-improve-mlb-top1-model-selection',
    prompt: 'Build it.',
    endpoint: 'east',
    priority: 50,
  })

  /** The terminal result the queue publishes for the intake these tests dispatch. */
  function resultFor(overrides: Record<string, string> = {}): Parameters<OneshotResultsConsumer['handle']>[0] {
    return {
      // Published after the intake it answers, so the generation guard reads it as a real answer.
      entryId: '1700000000100-1',
      id: 'job-10481',
      status: 'done',
      exit: '0',
      requester: ONESHOT_REQUESTER,
      idempotency_key: 'taskboard:10481',
      ...overrides,
    }
  }

  /**
   * The dispatch half of a process that dies on one write.
   *
   * A container recreate does not fail a call, it stops the process. A store that throws on the
   * chosen status produces the identical durable outcome -- that write never reaches the taskboard
   * -- without needing a real kill, and every other call still goes through the real store so the
   * claim and its process-local credential are the real thing.
   */
  function crashOn(store: TaskboardHttpRunStore, status: string): OneshotDispatcherRunStore {
    return {
      createOrReuse: (event, target) => store.createOrReuse(event, target),
      findByTask: (taskId) => store.findByTask(taskId),
      postComment: (taskId, agent, content) => store.postComment(taskId, agent, content),
      async update(runId, update) {
        if (update.status === status) throw new Error('agent_run_update_failed:502')
        await store.update(runId, update)
      },
    }
  }

  /** Run the In-Progress dispatch through `store`, with the intake stubbed so no queue is needed. */
  function dispatchThrough(store: TaskboardRunStore) {
    return processTaskboardEvent(statusEvent(), {
      sender: { async send() { throw new Error('oneshot mode must not send a worker job') } },
      runs: store,
      oneshot: { async submit() { return { ok: true as const, id: '1700000000000-1', duplicate: false, spec } } },
    })
  }

  test('transient list, row and claim recovery failures retain result debt until retry succeeds', async () => {
    await withEnv({ TASKBOARD_DISPATCH_DELIVERY: 'oneshot-queue' }, async () => {
      const { row, comments, fetchImpl: boardFetch } = fencedTaskboard()
      // The release results consumer reconciles comment receipts before it settles (12264).
      // Serve the comment history the same way the other restart tests do.
      const fetchImpl = ((input: any, init?: any) => {
        if (String(input).endsWith('/api/tasks/10481/comments') && (!init?.method || init.method === 'GET')) {
          return Promise.resolve(Response.json(comments.map((comment) => ({ ...comment, agent: ONESHOT_REQUESTER }))))
        }
        return boardFetch(input, init)
      }) as typeof fetch
      const originalFetch = globalThis.fetch, redis = new FakeStreamRedis()
      globalThis.fetch = fetchImpl
      try {
        const storeA = new TaskboardHttpRunStore('http://taskboard.local', 'dispatcher-token', {}, '', 'claimant-A')
        createOneshotDispatcherWiring({env:{...QUEUE_ENV},runStore:storeA,clientFactory:()=>redis})
        expect((await dispatchThrough(storeA)).action).toBe('sent')
        const baseline = comments.length
        const storeB = new TaskboardHttpRunStore('http://taskboard.local', 'dispatcher-token', {}, '', 'claimant-B')
        const wiring = createOneshotDispatcherWiring({env:{...QUEUE_ENV},runStore:storeB,clientFactory:()=>redis})
        for (const failed of ['list', 'row', 'recover', 'live']) {
          globalThis.fetch = (async (url: any, init?: any) => {
            const value = String(url)
            const matches = failed === 'list' ? value.includes('/api/agent-runs?')
              : failed === 'row' ? value.endsWith('/api/agent-runs/4242') && (init?.method ?? 'GET') === 'GET'
                : value.endsWith('/claim/recover')
            return matches ? new Response(failed==='live'?'{"detail":"agent_run_claim_live"}':'{}', {status:failed==='live'?409:503}) : fetchImpl(url,init)
          }) as typeof fetch
          expect((await wiring.results.handle(resultFor())).action).toBe('failed')
          expect(comments).toHaveLength(baseline)
          expect(redis.argsFor('XACK')).toEqual([])
          expect(row.status).toBe('spawning')
        }
        row.claim_lease_expires_at = new Date(Date.now()-1).toISOString()
        globalThis.fetch = fetchImpl
        expect((await wiring.results.handle(resultFor())).action).toBe('commented')
        expect(row.status).toBe('succeeded')
        expect(comments).toHaveLength(baseline+1)
        expect(redis.argsFor('XACK')).toHaveLength(1)
      } finally {globalThis.fetch=originalFetch}
    })
  })

  test('pre-intake dispatching does not submit admission evidence to the taskboard', async () => {
    await withEnv({ TASKBOARD_DISPATCH_DELIVERY: 'oneshot-queue' }, async () => {
      const updates: Array<{ runId: number; update: Record<string, unknown> }> = []
      const runs = {
        async createOrReuse() { return { id: 4242, status: 'queued', dispatch_claim_allowed: true } as never },
        async update(runId: number, update: Record<string, unknown>) {
          if (update.status === 'dispatching' && ('dispatch_message_id' in update || 'dispatched_agent_id' in update)) {
            throw new Error('agent_run_update_failed:409')
          }
          updates.push({ runId, update })
        },
        async postComment() {},
      }
      expect((await dispatchThrough(runs)).action).toBe('sent')
      const dispatching = updates.find((entry) => entry.update.status === 'dispatching')
      expect(dispatching?.update).toEqual({ status: 'dispatching' })
      // Admission evidence enters the row atomically with spawning, after the intake exists.
      const spawning = updates.find((entry) => entry.update.status === 'spawning')
      expect(spawning?.update).toMatchObject({
        dispatch_message_id: '1700000000000-1',
        dispatched_agent_id: 'oneshot-queue:east',
      })
    })
  })

  test('a brokered dispatch still PATCHes a bare dispatching status', async () => {
    const updates: Array<Record<string, unknown>> = []
    const runs = {
      async createOrReuse() { return { id: 4242, status: 'queued', dispatch_claim_allowed: true } as never },
      async update(_runId: number, update: Record<string, unknown>) { updates.push(update) },
      async postComment() {},
    }
    await withEnv({ TASKBOARD_DISPATCH_DELIVERY: 'launch' }, async () => {
      await processTaskboardEvent(statusEvent(), {
        sender: { async send() { return { ok: true, id: 'msg-1' } } },
        runs,
      }, { resolveRepo: false, defaultCwd: '/project/example-analysis' })
    })
    // The one-shot tuple is a one-shot contract. Leaking it into the brokered path would stamp
    // `oneshot-queue` on a run that a Codex peer is about to be told about.
    expect(updates.find((update) => update.status === 'dispatching')).toEqual({ status: 'dispatching' })
  })

  test('the pending placeholder never reads back as a live intake entry id', () => {
    expect(oneshotIntakeEntryId('1700000000000-1')).toBe('1700000000000-1')
    expect(oneshotIntakeEntryId(oneshotPendingIntakeId('tb-10481-12'))).toBeNull()
    expect(oneshotIntakeEntryId('oneshot:pending:anything')).toBeNull()
    expect(oneshotIntakeEntryId(null)).toBeNull()
    expect(oneshotIntakeEntryId('   ')).toBeNull()
    // The tuple is always complete: whatever is passed for the intake, some non-empty value lands
    // in `dispatch_message_id`, which is the whole point of the placeholder.
    const tuple = oneshotRecoveryTuple(statusEvent())
    expect(Object.values(tuple).every((value) => typeof value === 'string' && value.trim() !== '')).toBe(true)
    expect(tuple.dispatch_message_id).toBe(oneshotPendingIntakeId(tuple.dispatch_job_id))
    expect(oneshotDispatchedAgentId(null)).toBe('oneshot-queue:pending')
    expect(oneshotDispatchedAgentId('east')).toBe('oneshot-queue:east')
  })

  test('a restarted dispatcher settles a one-shot run through claim/recover, and a stale writer is refused', async () => {
    await withEnv({ TASKBOARD_DISPATCH_DELIVERY: 'oneshot-queue' }, async () => {
      const { row, comments, calls, tokens, fetchImpl } = fencedTaskboard()
      const originalFetch = globalThis.fetch
      globalThis.fetch = (input, init) => {
        if (String(input).endsWith('/api/tasks/10481/comments') && (!init?.method || init.method === 'GET')) {
          return Promise.resolve(Response.json(comments.map((comment) => ({ ...comment, agent: ONESHOT_REQUESTER }))))
        }
        return fetchImpl(input, init)
      }
      const logs: string[] = []
      try {
        const redis = new FakeStreamRedis()
        // Process A: claim, then the full dispatch walk — intent-only `dispatching`, then
        // `spawning` with the real intake id. The normal queue shape: the row sits on
        // `spawning` until the settle moves it, and the fence it was stamped with lives only in
        // process A's memory.
        const storeA = new TaskboardHttpRunStore('http://taskboard.local', 'dispatcher-token', {}, '', 'claimant-A')
        createOneshotDispatcherWiring({
          env: { ...QUEUE_ENV },
          runStore: storeA,
          clientFactory: () => redis,
          log: (line) => { logs.push(line) },
        })
        expect((await dispatchThrough(storeA)).action).toBe('sent')
        expect(String(row.status)).toBe('spawning')
        expect(String(row.dispatch_message_id)).toBe('1700000000000-1')
        // Nothing about the fence is written to the queue Redis: the credential is
        // process-local, so a restarted process holds no copy of it.
        expect(redis.argsFor('SETEX')).toEqual([])
        // The intake comment is posted on the ticket; the result comment is the one this test
        // is counting, so take the baseline before the result arrives.
        const intakeComments = comments.length
        expect(intakeComments).toBe(1)
        const fenceAtClaim = Number(row.claim_fencing_token)
        expect(fenceAtClaim).toBeGreaterThan(0)

        // Process B: a new process, a new claimant id, an empty credential map. The only way to
        // the row is the server's own recover contract — and this row satisfies it: a
        // `spawning` status with the full correlation tuple, written after intake acceptance.
        row.claim_lease_expires_at = new Date(Date.now()-1).toISOString()
        const storeB = new TaskboardHttpRunStore('http://taskboard.local', 'dispatcher-token', {}, '', 'claimant-B')
        const wiringB = createOneshotDispatcherWiring({
          env: { ...QUEUE_ENV },
          runStore: storeB,
          clientFactory: () => redis,
          log: (line) => { logs.push(line) },
        })
        const settled = await wiringB.results.handle(resultFor())
        expect(settled.action).toBe('commented')
        // The row walked to terminal through exactly one recovery, and recovery ROTATED the
        // fence: ownership moved to B and A's credential stopped being the row's.
        expect(calls.filter((call) => call.includes('/claim/recover'))).toHaveLength(1)
        expect(String(row.status)).toBe('succeeded')
        expect(Number(row.claim_fencing_token)).toBeGreaterThan(fenceAtClaim)
        expect(String(row.claim_owner_id)).toBe('claimant-B')
        expect(comments).toHaveLength(intakeComments + 1)

        // The second-writer detector: process A is still alive with the pre-restart credential
        // (a recreate that raced, a doubled dispatcher). Its next write carries the old fence and
        // the server refuses it; the recovery it then attempts is refused on status grounds, so
        // the write fails closed and the row stays where B left it.
        await expect(storeA.update(4242, { status: 'failed' })).rejects.toThrow('agent_run_update_claim_unrecoverable')
        expect(String(row.status)).toBe('succeeded')
        // The fence is a secret: no minted claim token reaches a ticket comment, a write on the
        // shared queue, or either process's log.
        const commentText = comments.map((comment) => comment.content).join('\n')
        const busText = redis.calls.map((call) => [call.cmd, ...call.args].join(' ')).join('\n')
        for (const token of tokens) {
          expect(commentText).not.toContain(token)
          expect(busText).not.toContain(token)
          expect(logs.join('\n')).not.toContain(token)
        }
      } finally {
        globalThis.fetch = originalFetch
      }
    })
  })

  test('a restart that leaves the row on dispatching: recovery refuses, the comment posts once', async () => {
    await withEnv({ TASKBOARD_DISPATCH_DELIVERY: 'oneshot-queue' }, async () => {
      const { row, comments, calls, tokens, fetchImpl } = fencedTaskboard()
      const originalFetch = globalThis.fetch
      globalThis.fetch = (input, init) => {
        if (String(input).endsWith('/api/tasks/10481/comments') && (!init?.method || init.method === 'GET')) {
          return Promise.resolve(Response.json(comments.map((comment) => ({ ...comment, agent: ONESHOT_REQUESTER }))))
        }
        return fetchImpl(input, init)
      }
      const logs: string[] = []
      try {
        const redis = new FakeStreamRedis()
        // The intake ledger holds the entry id the intake recorded before the crash: the one
        // state in which a release is possible at all. Without it the release is undetermined
        // by design and the test could not pin the non-retryable path's release.
        const intakeLedger = new MemoryOneshotIntakeLedger()
        await intakeLedger.record(oneshotIdempotencyKey(10481), '1700000000000-1')
        // Process A: claim, intent-only `dispatching`, then the container is recreated before
        // the `spawning` PATCH lands. This is the shape that stranded #12100's run 1300.
        const storeA = new TaskboardHttpRunStore('http://taskboard.local', 'dispatcher-token', {}, '', 'claimant-A')
        createOneshotDispatcherWiring({
          env: { ...QUEUE_ENV },
          runStore: storeA,
          clientFactory: () => redis,
          log: (line) => { logs.push(line) },
        })
        expect((await dispatchThrough(crashOn(storeA, 'spawning'))).action).toBe('dispatch_failed')
        // The crash shape: the row never left `dispatching`, and nothing about the fence is on
        // the queue Redis to read back — process A's credential died with the process.
        expect(String(row.status)).toBe('dispatching')
        expect(row.dispatch_message_id).toBeNull()
        expect(redis.argsFor('SETEX')).toEqual([])
        // Process A posts the intake comment on the ticket; the result comment is the one this
        // test is counting, so take the baseline before the result arrives.
        const intakeComments = comments.length
        expect(intakeComments).toBe(1)

        // Process B: a new process, a new claimant id, an empty credential map; the ledger
        // it settles against holds the recorded intake id.
        const storeB = new TaskboardHttpRunStore('http://taskboard.local', 'dispatcher-token', {}, '', 'claimant-B')
        const wiringB = createOneshotDispatcherWiring({
          env: { ...QUEUE_ENV },
          runStore: storeB,
          clientFactory: () => redis,
          intakeLedger,
          log: (line) => { logs.push(line) },
        })
        const settled = await wiringB.results.handle(resultFor())
        expect(settled.action).toBe('commented')
        // Recovery fails closed locally because this dispatching row has no admission evidence.
        expect(calls.filter((call) => call.includes('/claim/recover'))).toHaveLength(0)
        expect(String(row.status)).toBe('dispatching')
        // The non-retryable settle released the intake ledger entry BEFORE re-throwing: the
        // re-move the comment recommends is not blocked by a ledger entry for a build whose
        // terminal state the taskboard refused.
        expect(await intakeLedger.get(oneshotIdempotencyKey(10481))).toBeNull()
        expect(logs.filter((line) => line === 'oneshot_intake_released task=10481 reason=terminal_result')).toHaveLength(1)
        // The refusal is two loud lines by design: the dispatcher names the run row it could
        // not move, the consumer names the job and the error.
        expect(comments).toHaveLength(intakeComments + 1)
        const unrecoverable = logs.filter((line) => line.startsWith('oneshot_result_run_settle_unrecoverable'))
        expect(unrecoverable.filter((line) => line.includes(' run=4242'))).toHaveLength(1)
        expect(unrecoverable.filter((line) => !line.includes(' run=')
          && line.includes('error=agent_run_update_unfenced_refused'))).toHaveLength(1)
        // A redelivery of the same result must not re-comment.
        await wiringB.results.handle(resultFor())
        expect(comments).toHaveLength(intakeComments + 1)
        // The fence is a secret: the minted claim token reaches no ticket comment, no write on
        // the shared queue and no log line.
        const commentText = comments.map((comment) => comment.content).join('\n')
        const busText = redis.calls.map((call) => [call.cmd, ...call.args].join(' ')).join('\n')
        for (const token of tokens) {
          expect(commentText).not.toContain(token)
          expect(busText).not.toContain(token)
          expect(logs.join('\n')).not.toContain(token)
        }
      } finally {
        globalThis.fetch = originalFetch
      }
    })
  })

  test('a row an older build wrote without the tuple is refused by recovery and comments once', async () => {
    await withEnv({ TASKBOARD_DISPATCH_DELIVERY: 'oneshot-queue' }, async () => {
      const { row, comments, calls, fetchImpl } = fencedTaskboard()
      const originalFetch = globalThis.fetch
      globalThis.fetch = (input, init) => {
        if (String(input).endsWith('/api/tasks/10481/comments') && (!init?.method || init.method === 'GET')) {
          return Promise.resolve(Response.json(comments.map((comment) => ({ ...comment, agent: ONESHOT_REQUESTER }))))
        }
        return fetchImpl(input, init)
      }
      const logs: string[] = []
      try {
        const redis = new FakeStreamRedis()
        const storeA = new TaskboardHttpRunStore('http://taskboard.local', 'dispatcher-token', {}, '', 'claimant-A')
        createOneshotDispatcherWiring({
          env: { ...QUEUE_ENV }, runStore: storeA, clientFactory: () => redis,
        })
        expect((await dispatchThrough(crashOn(storeA, 'spawning'))).action).toBe('dispatch_failed')
        // Strip the correlation tuple the way an older release leaves it: fenced row, no tuple,
        // in a status recovery would otherwise accept. The client must fail closed on the
        // missing field before it sends a recovery the server could only refuse.
        row.status = 'running'
        row.dispatch_job_id = null
        row.dispatch_thread_key = null
        row.dispatch_message_id = null
        row.dispatched_agent_id = null
        const intakeComments = comments.length

        const storeB = new TaskboardHttpRunStore('http://taskboard.local', 'dispatcher-token', {}, '', 'claimant-B')
        const wiringB = createOneshotDispatcherWiring({
          env: { ...QUEUE_ENV }, runStore: storeB, clientFactory: () => redis, log: (line) => { logs.push(line) },
        })
        const settled = await wiringB.results.handle(resultFor({ id: 'job-10481-legacy' }))
        expect(settled.action).toBe('commented')
        // No recovery request at all: the tuple check refuses locally.
        expect(calls.filter((call) => call.includes('/claim/recover'))).toEqual([])
        expect(String(row.status)).toBe('running')
        expect(comments).toHaveLength(intakeComments + 1)
        // Two loud lines: the row named and the error named.
        const unrecoverable = logs.filter((line) => line.startsWith('oneshot_result_run_settle_unrecoverable'))
        expect(unrecoverable.filter((line) => line.includes(' run=4242'))).toHaveLength(1)
        expect(unrecoverable.filter((line) => !line.includes(' run=')
          && line.includes('error=agent_run_update_unfenced_refused'))).toHaveLength(1)
      } finally {
        globalThis.fetch = originalFetch
      }
    })
  })
})

describe('oneshot queue boot contract (#12024 r5)', () => {
  const spec = buildOneshotIntakeSpec({
    taskId: 10481,
    repo: 'example-team/example-analysis',
    base: 'release-01.09.26a',
    branch: 'feat/10481-improve-mlb-top1-model-selection',
    prompt: 'Build it.',
    endpoint: 'east',
    priority: 50,
  })

  function intakeRuns(opts: { comments?: Array<{ taskId: number; agent: string; content: string }>; updates?: any[] } = {}) {
    const comments = opts.comments ?? []
    const updates = opts.updates ?? []
    return {
      async createOrReuse() { return { id: 4242, status: 'queued', dispatch_claim_allowed: true } as any },
      async update(runId: number, update: Record<string, unknown>) { updates.push({ runId, update }) },
      async postComment(taskId: number, agent: string, content: string) { comments.push({ taskId, agent, content }) },
    }
  }

  test('the oneshot Redis must be pinned; the A2A bus REDIS_URL is never a fallback', () => {
    // The compose default for REDIS_URL is the container-local Redis, which the fleet queue never
    // reads. Accepting it produced tickets that looked dispatched and never ran.
    expect(resolveOneshotRedisUrl({ REDIS_URL: 'redis://redis:6379' }))
      .toEqual({ ok: false, error: 'oneshot_queue_redis_url_required' })
    expect(resolveOneshotRedisUrl({}))
      .toEqual({ ok: false, error: 'oneshot_queue_redis_url_required' })
    expect(resolveOneshotRedisUrl({ TASKBOARD_DISPATCH_ONESHOT_REDIS_URL: '   ' }))
      .toEqual({ ok: false, error: 'oneshot_queue_redis_url_required' })
    // When pinned, the pin wins and is trimmed; the bus URL stays irrelevant.
    expect(resolveOneshotRedisUrl({
      REDIS_URL: 'redis://redis:6379',
      TASKBOARD_DISPATCH_ONESHOT_REDIS_URL: ' redis://192.0.2.45:16379 ',
    })).toEqual({ ok: true, url: 'redis://192.0.2.45:16379' })
  })

  test('the blocking results consumer never shares the intake connection', async () => {
    const made: Array<{ url: string; role: string; sent: string[] }> = []
    const factory = (url: string, role: string) => {
      const client: { url: string; role: string; sent: string[]; send(cmd: string, args: string[]): Promise<string> } = {
        url,
        role,
        sent: [],
        async send(cmd: string, _args: string[]) { this.sent.push(cmd); return 'ok' },
      }
      made.push(client)
      return client
    }

    const buses = createOneshotRedisClients('redis://192.0.2.45:16379', factory)

    expect(made).toHaveLength(2)
    expect(made[0]!.url).toBe('redis://192.0.2.45:16379')
    // The role tells the factory which connection blocks, so only the intake one gets a liveness probe.
    expect(made.map((m) => m.role)).toEqual(['intake', 'results'])
    expect(buses.intake).not.toBe(buses.results)
    await buses.results.send('XREADGROUP', ['GROUP', 'g', 'c', 'BLOCK', '2000', 'STREAMS', 'oneshot:results', '>'])
    await buses.intake.send('XADD', ['oneshot:intake', '*', 'spec', '{}'])
    // The blocking read took the consumer's own connection; the dispatch write went to the other.
    expect(made[1]!.sent).toEqual(['XREADGROUP'])
    expect(made[0]!.sent).toEqual(['XADD'])
  })

  test('only the non-blocking intake connection runs the Redis liveness probe', () => {
    expect(oneshotRedisClientOptions('intake')).toEqual({ label: 'taskboard-oneshot-intake', probe: true })
    expect(oneshotRedisClientOptions('results')).toEqual({ label: 'taskboard-oneshot-results', probe: false })
  })

  test('a successful intake arms the await watchdog for that ticket', async () => {
    await withEnv({ TASKBOARD_DISPATCH_DELIVERY: 'oneshot-queue' }, async () => {
      const tracked: Array<{ taskId: number }> = []
      const comments: Array<{ taskId: number; agent: string; content: string }> = []
      const result = await processTaskboardEvent(statusEvent(), {
        sender: { async send() { throw new Error('the queue owns the build, not the sender') } },
        runs: intakeRuns({ comments }),
        oneshot: { async submit() { return { ok: true as const, id: '1700000000000-1', duplicate: false, spec } } },
        oneshotAwait: { async track(input) { tracked.push({ taskId: input.taskId }) } },
      })
      expect(result).toMatchObject({ action: 'sent' })
      expect(tracked).toEqual([{ taskId: 10481 }])
    })
  })

  test('a watchdog registration failure never changes the dispatch outcome', async () => {
    await withEnv({ TASKBOARD_DISPATCH_DELIVERY: 'oneshot-queue' }, async () => {
      const logs: string[] = []
      const comments: Array<{ taskId: number; agent: string; content: string }> = []
      const result = await processTaskboardEvent(statusEvent(), {
        sender: { async send() { throw new Error('the queue owns the build, not the sender') } },
        runs: intakeRuns({ comments }),
        log: (message: string) => { logs.push(message) },
        oneshot: { async submit() { return { ok: true as const, id: '1700000000000-1', duplicate: false, spec } } },
        oneshotAwait: { async track() { throw new Error('redis down') } },
      })
      expect(result).toMatchObject({ action: 'sent', message_id: '1700000000000-1' })
      expect(comments).toHaveLength(1)
      expect(logs.some((line) => line.startsWith('oneshot_await_track_failed'))).toBe(true)
    })
  })

  test('the intake comment carries the truncation warning from the submit result', async () => {
    await withEnv({ TASKBOARD_DISPATCH_DELIVERY: 'oneshot-queue' }, async () => {
      const comments: Array<{ taskId: number; agent: string; content: string }> = []
      const result = await processTaskboardEvent(statusEvent(), {
        sender: { async send() { throw new Error('the queue owns the build, not the sender') } },
        runs: intakeRuns({ comments }),
        oneshot: {
          async submit() {
            return {
              ok: true as const, id: '1700000000000-1', duplicate: false, spec,
              promptTruncated: true,
              promptNote: 'Ticket text was truncated: the description was shortened to the 20 000 character intake budget before the build prompt was assembled.',
            }
          },
        },
      })
      expect(result).toMatchObject({ action: 'sent' })
      expect(comments[0]!.content).toContain('Warning: Ticket text was truncated')
      expect(comments[0]!.content).toContain('20 000 character')
    })
  })

  test('the intake comment states that a re-move after a terminal result starts a new build', async () => {
    await withEnv({ TASKBOARD_DISPATCH_DELIVERY: 'oneshot-queue' }, async () => {
      const comments: Array<{ taskId: number; agent: string; content: string }> = []
      await processTaskboardEvent(statusEvent(), {
        sender: { async send() { throw new Error('the queue owns the build, not the sender') } },
        runs: intakeRuns({ comments }),
        oneshot: { async submit() { return { ok: true as const, id: '1700000000000-1', duplicate: false, spec } } },
      })
      expect(comments[0]!.content).toContain('starts a NEW build')
      expect(comments[0]!.content).toContain('non-terminal')
    })
  })
})

describe('oneshot dispatcher wiring (#12024 r7)', () => {
  const QUEUE_ENV: Record<string, string | undefined> = {
    TASKBOARD_DISPATCH_ONESHOT_REDIS_URL: 'redis://192.0.2.45:16379',
    TASKBOARD_DISPATCH_PROJECT_BASE_MAP: '7=release-01.09.26a',
  }
  const REMOTE_REPO: TaskboardProjectRepoResolver = async () => ({
    ok: true,
    project_id: 7,
    launch_worktree: 'http://forgejo.local/example-team/example-analysis.git@release-01.09.26a',
    source: 'project-git-url',
  })
  // Type-versioned in r8: the base release wrote this key as a SET, and a ZSET under the same name
  // answers WRONGTYPE on both the read and the write, which fail open.
  const COMMENTED_KEY = `oneshot:results:commented:v2:${ONESHOT_RESULTS_GROUP}`
  const NOTICE_KEY = `oneshot:dispatch:timeout-noticed:v2:${ONESHOT_RESULTS_GROUP}`
  // The name this series wrote before round 11 versioned it. A bus that still holds the SET must not
  // be able to reach the sorted-set code path under it.
  const LEGACY_NOTICE_KEY = `oneshot:dispatch:timeout-noticed:${ONESHOT_RESULTS_GROUP}`
  const AWAIT_KEY = oneshotAwaitKey(ONESHOT_RESULTS_GROUP)
  /** Tickets whose await-timeout notice is still marked as posted. */
  const noticeMembers = (redis: FakeStreamRedis) => redis.zMembers(NOTICE_KEY).map(([member]) => member)

  /** Build the whole queue mode against one fake Redis and one fake run store. */
  function makeWiring(opts: {
    env?: Record<string, string | undefined>
    runStore: OneshotDispatcherRunStore
    now?: () => number
    log?: (message: string) => void
    /** Share one bus between two wirings, the way two dispatcher processes share one Redis. */
    redis?: FakeStreamRedis
  }) {
    const redis = opts.redis ?? new FakeStreamRedis()
    const wiring = createOneshotDispatcherWiring({
      env: { ...QUEUE_ENV, ...(opts.env ?? {}) },
      runStore: opts.runStore,
      runtimeConfig: { async config() { return { found: true, stale: false, fallback: false, migration_mode: 'store',
        value: { input_chars: 2000, input_chars_max: 16000, retry_batch_size_max: 16, output_chars: 500, retry_batch_size: 16, delivery_ttl_sec: 60 } } as never } },
      repoResolver: REMOTE_REPO,
      branchLister: async () => ({ ok: true, branches: ['release-01.09.26a'] }),
      clientFactory: () => redis,
      ...(opts.log ? { log: opts.log } : {}),
      ...(opts.now ? { now: opts.now } : {}),
    })
    return { redis, wiring }
  }

  function terminalResult(overrides: Record<string, string> = {}): Parameters<OneshotResultsConsumer['handle']>[0] {
    return {
      // A result is always published AFTER the intake it answers, because both ids come off the
      // same Redis. The fake mints intake ids from 1700000000001-1 upward, so the default result
      // id sits past them: a default result is a real answer, not an artifact older than the
      // build it claims to settle (#12024 r10 settle-generation guard). Tests that want a stale
      // result pass an older `entryId` explicitly.
      entryId: '1700000000100-1',
      id: 'job-10481',
      status: 'done',
      exit: '0',
      requester: ONESHOT_REQUESTER,
      idempotency_key: 'taskboard:10481',
      ...overrides,
    }
  }

  function liveRunStore(opts: {
    /** The intake entry the run row points at; defaults to the one the fake queue records first. */
    dispatchMessageId?: string
    updateThrows?: boolean
    /** The status the row is created with; `dispatching` is the crash-before-spawning shape. */
    createStatus?: string
    /**
     * The status the row currently sits on. The fake ALWAYS reports it from `findByTask` and
     * ALWAYS enforces the transition map below, so a settle that PATCHes a forbidden transition
     * gets the same 422 the live taskboard returns — with or without this option.
     */
    status?: string
    profile?: string
    /** Refuse only selected writes, so a test can fail the settle without failing the claim. */
    failOn?: (update: Record<string, unknown>) => boolean
    /**
     * The error a refused write throws. Defaults to the non-retryable claim refusal; a test that
     * wants the RETRYABLE class (a taskboard 5xx) or a content 422 names it, because the
     * dispatcher now branches on exactly that classification.
     */
    failWith?: string
  } = {}): OneshotDispatcherRunStore & {
    comments: string[]
    updates: Array<{ runId: number; update: Record<string, unknown> }>
    updateAttempts: number
    status: string
  } {
    const comments: string[] = []
    const updates: Array<{ runId: number; update: Record<string, unknown> }> = []
    const state = {
      comments,
      updates,
      updateAttempts: 0,
      // A real non-terminal status, never `null`: the real store hands rows back from a
      // status-filtered query, so a status-blind row is a shape production cannot produce, and a
      // fake that reports one lets every default-store test settle without ever meeting the
      // transition map (#12024 r13 CR finding 5).
      status: opts.status ?? 'spawning',
      // The run row follows the intake the dispatcher last wrote, the way the real store does: the
      // `spawning` PATCH carries `dispatch_message_id`, so after a re-move the row names the NEW
      // build. A fixture pinned to the first intake would make every later generation look stale
      //, which is the opposite of what the real dispatcher records.
      intakeId: opts.dispatchMessageId ?? '1700000000001-1',
      // The intake path creates the run row before anything can settle it, so a store used by the
      // dispatch tests needs both halves of the lifecycle. Each fired claim starts a fresh run row
      // the way the real taskboard does, so a re-move after a failed terminal write is not
      // poisoned by the row's previous (mid-transition) state.
      async createOrReuse() {
        state.status = opts.createStatus ?? 'queued'
        return { id: 4242, status: state.status, dispatch_claim_allowed: true } as never
      },
      async findByTask() {
        // The id FakeStreamRedis hands out for the FIRST intake of a test, so the compare-and-clear
        // release matches by default; a test that wants a mismatch overrides it.
        return {
          id: 4242,
          dispatch_message_id: state.intakeId,
          status: state.status, ...(opts.profile ? {profile:opts.profile} : {}),
        } as never
      },
      async postComment(_taskId: number, _agent: string, content: string) {
        comments.push(content)
      },
      async update(runId: number, update: Record<string, unknown>) {
        state.updateAttempts += 1
        // Recorded before the refusal: a test asserting WHICH write was refused has to see it.
        updates.push({ runId, update })
        const intake = update.dispatch_message_id
        if (typeof intake === 'string' && intake) state.intakeId = intake
        if (opts.updateThrows || opts.failOn?.(update)) {
          throw new Error(opts.failWith ?? 'agent_run_update_unfenced_refused')
        }
        if (typeof update.status === 'string' && update.status !== state.status) {
          if (!AGENT_RUN_TRANSITIONS[state.status]?.includes(update.status)) {
            // The live taskboard refuses a forbidden transition with 422, which is exactly what
            // the dispatcher must classify as non-retryable.
            throw new Error('agent_run_update_failed:422')
          }
        }
        if (typeof update.status === 'string') state.status = update.status
      },
    }
    return state
  }

  // The live taskboard's agent-run state machine (moltdev-taskboard `app.py`,
  // `AGENT_RUN_TRANSITIONS`), encoded in the fake run store so a settle that PATCHes a forbidden
  // transition gets the 422 the live taskboard returns (#12024 r12 / #12100). `running` reaches
  // every terminal status except `duplicate_suppressed`.
  const AGENT_RUN_TRANSITIONS: Record<string, readonly string[]> = {
    queued: ['dispatching', 'cancelled', 'duplicate_suppressed'],
    dispatching: ['preflight_failed', 'spawning', 'config_invalid', 'cancelled'],
    spawning: ['running', 'failed', 'endpoint_failed', 'spawning'],
    running: ['succeeded', 'failed', 'timeout', 'cancelled', 'preflight_failed', 'config_invalid', 'endpoint_failed'],
  }

  // #12024 r13 CR finding 5: the fake enforced that map only when a test passed `status`, and
  // `findByTask` then handed back a row with NO status at all — a shape the real store cannot
  // produce, because its rows come off a status-filtered query. Every default-store test therefore
  // settled a status-blind row and proved nothing about the walk (mutation "map never enforced"
  // failed exactly one test). The fake now always reports a status and always enforces the map.
  test('the fake run store always reports a status and always enforces the transition map', async () => {
    const runStore = liveRunStore()
    // A default row carries a real non-terminal status, and `findByTask` reports it.
    expect((await runStore.findByTask(10481))!.status).toBe('spawning')
    // The map is on with no opt-in: `spawning -> succeeded` is the #12100 422.
    expect(runStore.updateAttempts).toBe(0)
    await expect(runStore.update(4242, { status: 'succeeded' })).rejects.toThrow('agent_run_update_failed:422')
    // And the legal walk through `running` is accepted.
    await runStore.update(4242, { status: 'running' })
    await runStore.update(4242, { status: 'succeeded' })
    expect((await runStore.findByTask(10481))!.status).toBe('succeeded')

    // The consequence that matters: a settle against the DEFAULT store is walked, not jumped.
    const settleStore = liveRunStore()
    const { wiring } = makeWiring({ runStore: settleStore })
    expect((await wiring.results.handle(terminalResult())).action).toBe('commented')
    expect(settleStore.updates.map((row) => row.update.status)).toEqual(['running', 'succeeded'])
  })

  test('TASKBOARD_DISPATCH_ONESHOT_COMMENTED_TTL_SEC reaches the results consumer', async () => {
    const runStore = liveRunStore()
    const { redis, wiring } = makeWiring({ runStore, env: { TASKBOARD_DISPATCH_ONESHOT_COMMENTED_TTL_SEC: '604800' } })
    await wiring.results.handle(terminalResult())
    // The EXPIRE the consumer actually sends, not the compiled default: main() used to pass
    // neither `env` nor `commentedTtlSec`, so 604800 became 2592000 on the wire.
    expect(redis.argsFor('EXPIRE')).toEqual([[COMMENTED_KEY, '604800']])
    expect(redis.ttl(COMMENTED_KEY)).toBe(604800)
  })

  test('an unset or junk commented TTL falls back to the compiled default', async () => {
    for (const value of [undefined, '0', '-5', 'abc']) {
      const { redis, wiring } = makeWiring({
        runStore: liveRunStore(),
        env: { TASKBOARD_DISPATCH_ONESHOT_COMMENTED_TTL_SEC: value },
      })
      await wiring.results.handle(terminalResult({ status: 'refused', reason: 'no capacity' }))
      expect(redis.argsFor('EXPIRE')).toEqual([[COMMENTED_KEY, String(ONESHOT_COMMENTED_TTL_SEC_DEFAULT)]])
    }
  })

  test('a terminal result releases the intake ledger so a re-move pushes a second intake', async () => {
    const { redis, wiring } = makeWiring({ runStore: liveRunStore() })
    const request = { taskId: 10481, projectId: 7, title: 'Rebuild the selector' }

    const first = await wiring.intake.submit(request)
    expect(first.ok === true && first.duplicate === false).toBe(true)

    // While the build is unresolved the ledger still collapses the re-move — that is the point.
    const whileLive = await wiring.intake.submit(request)
    expect(whileLive.ok === true && whileLive.duplicate === true).toBe(true)
    expect(redis.intakeSpecs()).toHaveLength(1)

    const settled = await wiring.results.handle(terminalResult())
    expect(settled.action).toBe('commented')

    // The queue releases its own idempotency claim at terminal; the ledger has to follow or the
    // documented retry (Backlog -> In Progress) is a no-op until the dispatcher restarts.
    const afterTerminal = await wiring.intake.submit(request)
    expect(afterTerminal.ok === true && afterTerminal.duplicate === false).toBe(true)
    expect(redis.intakeSpecs()).toHaveLength(2)
  })

  // #12024 r8 SA finding: the release cleared whatever the ledger held. When the run row belongs to
  // an OLDER build than the entry the ledger tracks, that erase deletes the live intake id, the
  // dispatcher is left having commented an id it no longer tracks, and the next duplicate event
  // pushes a third intake for a build that is already running.
  test('a terminal result naming a different intake id does not release the live entry', async () => {
    const runStore = liveRunStore({ dispatchMessageId: '1700000000000-9' })
    const { redis, wiring } = makeWiring({ runStore })
    const request = { taskId: 10481, projectId: 7, title: 'Rebuild the selector' }
    const first = await wiring.intake.submit(request)
    expect(first.ok === true && first.duplicate === false).toBe(true)
    expect((await wiring.results.handle(terminalResult())).action).toBe('commented')

    const again = await wiring.intake.submit(request)
    expect(again.ok === true && again.duplicate === true).toBe(true)
    expect(redis.intakeSpecs()).toHaveLength(1)
  })

  test('the await timeout releases the intake ledger too', async () => {
    const clock = { now: 1_700_000_000_000 }
    const { redis, wiring } = makeWiring({ runStore: liveRunStore(), now: () => clock.now })
    const request = { taskId: 10481, projectId: 7, title: 'Rebuild the selector' }
    const first = await wiring.intake.submit(request)
    const firstId = first.ok === true ? first.id : ''
    // The real dispatch path always arms the await with the intake entry id it just pushed; the
    // release on the other side of the timeout has to be able to name that generation.
    await wiring.awaitWatchdog.track({
      taskId: 10481, intakeEntryId: firstId, dispatchedAt: clock.now - wiring.awaitWatchdog.timeoutMs - 1,
    })

    await wiring.awaitWatchdog.sweep()

    const afterTimeout = await wiring.intake.submit(request)
    expect(afterTimeout.ok === true && afterTimeout.duplicate === false).toBe(true)
    expect(redis.intakeSpecs()).toHaveLength(2)
  })

  for (const configState of ['null', 'missing'] as const) {
    test(`unavailable diagnostic config (${configState}) still delivers and retires an await timeout`, async () => {
      const clock = { now: 1_700_000_000_000 }
      const redis = new FakeStreamRedis()
      const runStore = liveRunStore()
      // Use the production wiring without makeWiring's always-published config fixture.
      const wiring = createOneshotDispatcherWiring({
        env: QUEUE_ENV,
        runStore,
        runtimeConfig: configState === 'null' ? null : {
          async config() { return { found: false } as never },
        },
        clientFactory: () => redis,
        now: () => clock.now,
      })
      await wiring.awaitWatchdog.track({ taskId: 10481, intakeEntryId: runStore.intakeId,
        dispatchedAt: clock.now - wiring.awaitWatchdog.timeoutMs - 1 })

      expect(await wiring.awaitWatchdog.sweep()).toBe(1)
      expect(runStore.status).toBe('failed')
      expect(runStore.updates.at(-1)?.update.failure_class).toBe('oneshot_no_result')
      expect(runStore.comments).toHaveLength(1)
      expect(runStore.comments[0]).toContain('never reported back')
      expect(await wiring.timeoutNotices.delivered(10481, runStore.intakeId)).toBe(true)
      expect(await wiring.timeoutNotices.pendingNotice(10481, runStore.intakeId)).toBeNull()
      expect(await wiring.awaitWatchdog.pendingCount()).toBe(0)

      clock.now += wiring.awaitWatchdog.timeoutMs + 1
      expect(await wiring.awaitWatchdog.sweep()).toBe(0)
      expect(runStore.comments).toHaveLength(1)
    })
  }

  test('a pending notice delivery failure does not prevent final timeout settlement', async () => {
    const clock = { now: 1_700_000_000_000 }
    const runStore = liveRunStore()
    const logs: string[] = []
    const postComment = runStore.postComment.bind(runStore)
    let down = true
    runStore.postComment = async (taskId, agent, content) => {
      if (down) throw new Error('comment unavailable')
      await postComment(taskId, agent, content)
    }
    const { redis, wiring } = makeWiring({ runStore, now: () => clock.now, log: (line) => logs.push(line) })
    const intakeId = runStore.intakeId
    await wiring.timeoutNotices.prepareNotice(10481, intakeId, 'previously prepared timeout')
    await wiring.awaitWatchdog.track({ taskId: 10481, intakeEntryId: intakeId,
      dispatchedAt: clock.now - wiring.awaitWatchdog.timeoutMs - 1 })

    expect(await wiring.awaitWatchdog.sweep()).toBe(1)
    expect(runStore.status).toBe('failed')
    expect(await wiring.awaitWatchdog.pendingCount()).toBe(0)
    expect(await wiring.timeoutNotices.pendingNotice(10481, intakeId)).not.toBeNull()
    expect(logs.some((line) => line.startsWith('oneshot_notice_delivery_deferred'))).toBe(true)
    expect(logs.some((line) => line.startsWith('oneshot_await_hook_failed'))).toBe(false)

    down = false
    const attempts = runStore.updateAttempts
    const restarted = makeWiring({ redis, runStore, now: () => clock.now }).wiring
    expect(await restarted.awaitWatchdog.sweep()).toBe(0)
    expect(runStore.comments).toHaveLength(1)
    expect(runStore.comments[0]).toContain('never reported back')
    expect(runStore.updateAttempts).toBe(attempts)
    expect(await restarted.timeoutNotices.pendingNotice(10481, intakeId)).toBeNull()
    expect(await restarted.awaitWatchdog.sweep()).toBe(0)
    expect(runStore.comments).toHaveLength(1)
  })

  test('a settlement refusal notice delivery failure retires the await and retries only delivery', async () => {
    const clock = { now: 1_700_000_000_000 }
    const runStore = liveRunStore({ updateThrows: true, failWith: 'agent_run_update_failed:422' })
    const logs: string[] = []
    const { redis, wiring } = makeWiring({ runStore, now: () => clock.now, log: (line) => logs.push(line) })
    const intakeId = runStore.intakeId
    await wiring.timeoutNotices.prepareNotice(10481, intakeId, 'already reported timeout')
    await wiring.timeoutNotices.deliverNotice(10481, intakeId, runStore.postComment.bind(runStore))
    const postComment = runStore.postComment.bind(runStore)
    let down = true
    runStore.postComment = async (taskId, agent, content) => {
      if (down) throw new Error('comment unavailable')
      await postComment(taskId, agent, content)
    }
    await wiring.awaitWatchdog.track({ taskId: 10481, intakeEntryId: intakeId,
      dispatchedAt: clock.now - wiring.awaitWatchdog.timeoutMs - 1 })

    expect(await wiring.awaitWatchdog.sweep()).toBe(1)
    expect(await wiring.awaitWatchdog.pendingCount()).toBe(0)
    expect(runStore.comments).toHaveLength(1)
    expect(logs.some((line) => line.startsWith('oneshot_notice_delivery_deferred'))).toBe(true)
    expect(logs.some((line) => line.startsWith('oneshot_await_hook_failed'))).toBe(false)

    down = false
    const attempts = runStore.updateAttempts
    const restarted = makeWiring({ redis, runStore, now: () => clock.now }).wiring
    expect(await restarted.awaitWatchdog.sweep()).toBe(0)
    expect(runStore.comments).toHaveLength(2)
    expect(runStore.comments[1]).toContain('settlement is now permanently refused')
    expect(await restarted.timeoutNotices.delivered(10481, intakeId, 'settlement-refusal')).toBe(true)
    expect(runStore.updateAttempts).toBe(attempts)
    expect(await restarted.awaitWatchdog.sweep()).toBe(0)
    expect(runStore.comments).toHaveLength(2)
  })

  // #12024 r10 CR finding (HIGH): the await-timeout hook derived its compare-and-clear target
  // from the run row and ignored the `intakeEntryId` the watchdog handed it. A stale member — one
  // that survived a swallowed clearOtherGenerations() error, the member-scan cap, a failed track()
  // for the new build, or the r10 plain-ZADD resurrection — therefore released the LIVE build's
  // intake ledger entry and wrote `oneshot_no_result` to the LIVE run row. The next In-Progress
  // redelivery passed the ledger check and pushed a second concurrent build onto a branch that was
  // already being built. The hook now acts only on the generation that timed out.
  test('a stale generation timing out leaves the live build and its run row alone', async () => {
    const clock = { now: 1_700_000_000_000 }
    const live: { intakeId: string } = { intakeId: '' }
    const comments: string[] = []
    const updates: Array<Record<string, unknown>> = []
    const logs: string[] = []
    const runStore: OneshotDispatcherRunStore = {
      async findByTask() { return { id: 4242, dispatch_message_id: live.intakeId } as never },
      async postComment(_taskId: number, _agent: string, content: string) { comments.push(content) },
      async update(_runId: number, update: Record<string, unknown>) { updates.push(update) },
    }
    const { redis, wiring } = makeWiring({ runStore, now: () => clock.now, log: (line) => { logs.push(line) } })
    const request = { taskId: 10481, projectId: 7, title: 'Rebuild the selector' }

    // The stale generation: armed first, already past its deadline.
    const stale = await wiring.intake.submit(request)
    const staleId = stale.ok === true ? stale.id : ''
    await wiring.awaitWatchdog.track({
      taskId: 10481,
      intakeEntryId: staleId,
      dispatchedAt: clock.now - wiring.awaitWatchdog.timeoutMs - 1,
    })

    // A newer build is live: the ledger holds ITS intake and the run row names it.
    expect(await wiring.intake.clearTask(10481, staleId)).toBe(true)
    const newer = await wiring.intake.submit(request)
    const liveId = newer.ok === true ? newer.id : ''
    live.intakeId = liveId
    expect(liveId).not.toBe(staleId)
    expect(redis.intakeSpecs()).toHaveLength(2)

    expect(await wiring.awaitWatchdog.sweep()).toBe(1)

    // Nothing was written against the live generation: no false failure notice, no run-row update.
    expect(comments).toEqual([])
    expect(updates).toEqual([])
    expect(logs.some((line) => line.startsWith('oneshot_await_timeout_stale'))).toBe(true)
    // The stale member is dropped rather than left to fire again.
    expect(await wiring.awaitWatchdog.pendingCount()).toBe(0)
    // And the live ledger entry survived: the ticket still reads as a duplicate, so no second
    // build is pushed onto the branch that is already building.
    const afterStaleTimeout = await wiring.intake.submit(request)
    expect(afterStaleTimeout.ok === true && afterStaleTimeout.duplicate === true).toBe(true)
    expect(redis.intakeSpecs()).toHaveLength(2)
  })

  // The generation the hook IS allowed to act on: the member names the same intake the run row
  // points at, so the timeout is the live build's own and the notice, the failure write and the
  // release all land on it.
  test('a timeout whose generation matches the run row still releases and fails that build', async () => {
    const clock = { now: 1_700_000_000_000 }
    const runStore = liveRunStore()
    const { redis, wiring } = makeWiring({ runStore, now: () => clock.now })
    const request = { taskId: 10481, projectId: 7, title: 'Rebuild the selector' }
    const first = await wiring.intake.submit(request)
    const firstId = first.ok === true ? first.id : ''
    expect(firstId).toBe('1700000000001-1')
    await wiring.awaitWatchdog.track({
      taskId: 10481,
      intakeEntryId: firstId,
      dispatchedAt: clock.now - wiring.awaitWatchdog.timeoutMs - 1,
    })

    expect(await wiring.awaitWatchdog.sweep()).toBe(1)
    expect(runStore.comments.filter((line) => line.includes('never reported back'))).toHaveLength(1)
    expect(runStore.updates.filter((row) => row.update.failure_class === 'oneshot_no_result')).toHaveLength(1)
    const afterTimeout = await wiring.intake.submit(request)
    expect(afterTimeout.ok === true && afterTimeout.duplicate === false).toBe(true)
    expect(redis.intakeSpecs()).toHaveLength(2)
  })

  // #12024 r9 CR finding (HIGH): the results consumer cleared the ticket's await member no matter
  // which build had armed it. A first comment that failed released the ledger, the operator
  // re-moved, build #2 armed its await, and the retry of build #1's result deleted it — leaving a
  // live build with no bound at all, the In-Progress-forever class this watchdog exists to close.
  // The clear is scoped to the dispatch generation now: a result answers only the intake that
  // reached the bus before it, and both ids are stream ids off the same Redis server.
  test('a late result for a previous build leaves the live build armed', async () => {
    const clock = { now: 1_700_000_000_000 }
    const { redis, wiring } = makeWiring({ runStore: liveRunStore(), now: () => clock.now })
    const request = { taskId: 10481, projectId: 7, title: 'Rebuild the selector' }

    const first = await wiring.intake.submit(request)
    const intakeOne = first.ok === true ? first.id : ''
    await wiring.awaitWatchdog.track({ taskId: 10481, intakeEntryId: intakeOne, dispatchedAt: clock.now })
    expect(await wiring.awaitWatchdog.pendingCount()).toBe(1)

    // Build #1 ends, the ticket is re-moved, and build #2 arms its own await.
    clock.now += 60_000
    expect(await wiring.intake.clearTask(10481, intakeOne)).toBe(true)
    const second = await wiring.intake.submit(request)
    expect(second.ok === true && second.duplicate === false).toBe(true)
    const intakeTwo = second.ok === true ? second.id : ''
    await wiring.awaitWatchdog.track({
      taskId: 10481,
      intakeEntryId: intakeTwo,
      dispatchedAt: clock.now,
      newBuild: true,
    })
    expect(await wiring.awaitWatchdog.pendingCount()).toBe(1)

    // Build #1's result is replayed after build #2 started. It was published between the two
    // intakes, so it cannot be the answer build #2 is waiting for.
    const late = terminalResult({ entryId: '1700000000001-9', id: 'job-10481-one' })
    expect((await wiring.results.handle(late)).action).toBe('commented')
    expect(await wiring.awaitWatchdog.pendingCount()).toBe(1)
    expect(redis.zMembers(AWAIT_KEY).map(([member]) => member)).toEqual([`taskboard:10481:${intakeTwo}`])

    // The answer that does belong to the live generation clears it, and only it.
    const live = terminalResult({ entryId: '1700000000300-1', id: 'job-10481-two' })
    expect((await wiring.results.handle(live)).action).toBe('commented')
    expect(await wiring.awaitWatchdog.pendingCount()).toBe(0)
  })

  // #12024 r10 CR finding (MEDIUM): the settle and the result comment were keyed on the ticket
  // alone. Build A died without its result reaching the dispatcher, the operator re-moved, build B
  // was dispatched and its run row took B's intake — then A's result surfaced late (the
  // results-stream/outbox delay past the await bound that the watchdog exists for) and settled B's
  // run row with A's outcome and commented the ticket with A. The settle now carries the result's
  // own stream id and refuses anything older than the run row's live intake.
  test('a late result from a replaced build neither settles the live run nor comments', async () => {
    const live: { intakeId: string } = { intakeId: '' }
    const comments: string[] = []
    const updates: Array<Record<string, unknown>> = []
    const logs: string[] = []
    const runStore: OneshotDispatcherRunStore = {
      async findByTask() { return { id: 4242, dispatch_message_id: live.intakeId } as never },
      async postComment(_taskId: number, _agent: string, content: string) { comments.push(content) },
      async update(_runId: number, update: Record<string, unknown>) { updates.push(update) },
    }
    const { redis, wiring } = makeWiring({ runStore, log: (line) => { logs.push(line) } })
    const request = { taskId: 10481, projectId: 7, title: 'Rebuild the selector' }

    // Build A is dispatched; its result never reaches the dispatcher.
    const a = await wiring.intake.submit(request)
    const intakeA = a.ok === true ? a.id : ''
    // The operator re-moves: build B is dispatched and the run row now names B's intake.
    expect(await wiring.intake.clearTask(10481, intakeA)).toBe(true)
    const b = await wiring.intake.submit(request)
    const intakeB = b.ok === true ? b.id : ''
    live.intakeId = intakeB
    expect(redis.intakeSpecs()).toHaveLength(2)

    // A's result arrives late. It was published between the two intakes, so it is older than the
    // intake the live run row points at and cannot answer it.
    const late = terminalResult({ entryId: '1700000000001-9', id: 'job-10481-a', status: 'done', exit: '0' })
    expect(await wiring.results.handle(late)).toEqual({
      action: 'ignored', id: 'job-10481-a', reason: 'stale_generation',
    })
    // B's run row is untouched and the ticket is not told A's outcome.
    expect(updates).toEqual([])
    expect(comments).toEqual([])
    expect(logs.some((line) => line.startsWith('oneshot_result_settle_stale'))).toBe(true)
    // B is still live on the ledger: the stale result released nothing, so no third build slips in.
    const again = await wiring.intake.submit(request)
    expect(again.ok === true && again.duplicate === true).toBe(true)
    expect(redis.intakeSpecs()).toHaveLength(2)

    // The drop is durable: a redelivery of A's result is a duplicate, not a late wrong comment.
    expect(await wiring.results.handle(late)).toEqual({
      action: 'ignored', id: 'job-10481-a', reason: 'duplicate',
    })
    expect(comments).toEqual([])
    expect(updates).toEqual([])
  })

  // The guard is identity-based, not a blanket refusal: a result published AFTER the live intake
  // reached the bus is exactly the answer that build is waiting for, and settles normally.
  test('a delayed result published after the replacement intake cannot settle the replacement generation', async () => {
    const runStore = liveRunStore(), {wiring, redis} = makeWiring({runStore})
    const request = {taskId:10481, projectId:7, title:'Two generations'}
    const first = await wiring.intake.submit(request), idA = first.ok ? first.id : ''
    await wiring.intake.clearTask(10481,idA)
    const second = await wiring.intake.submit(request), idB = second.ok ? second.id : ''
    runStore.intakeId = idB
    await wiring.awaitWatchdog.track({taskId:10481,intakeEntryId:idB,newBuild:true})
    const late = terminalResult({id:'job-A-delayed',intake_entry_id:idA,entryId:'1700000010000-0'})
    expect((await wiring.results.handle(late)).action).toBe('ignored')
    expect(runStore.updates).toHaveLength(0)
    expect(runStore.comments).toHaveLength(0)
    expect(await wiring.awaitWatchdog.awaitingGenerations(10481)).toEqual([idB])
    expect((await wiring.results.handle(terminalResult({id:'job-B',intake_entry_id:idB,entryId:'1700000010001-0'}))).action).toBe('commented')
    expect(runStore.status).toBe('succeeded')
    expect(await wiring.awaitWatchdog.awaitingGenerations(10481)).toEqual([])
    expect(redis.intakeSpecs()).toHaveLength(2)
  })

  test('an owned result with an unbound run retains debt instead of acknowledging it as stale', async () => {
    const comments: string[] = [], updates: unknown[] = []
    const runStore: OneshotDispatcherRunStore = {
      async findByTask(){return {id:4242,status:'dispatching',dispatch_message_id:null} as never},
      async postComment(_t,_a,c){comments.push(c)}, async update(_i,u){updates.push(u)},
    }
    const {wiring,redis} = makeWiring({runStore})
    const before = redis.argsFor('XACK').length
    expect((await wiring.results.handle(terminalResult({intake_entry_id:'1700000000001-1'}))).action).toBe('failed')
    expect(redis.argsFor('XACK')).toHaveLength(before)
    expect(comments).toEqual([]); expect(updates).toEqual([])
  })

  // A local model from the endpoint manifest; no model name is restated here (code review 6600).
  const LOCAL_MODEL = [...ONESHOT_ENDPOINT_REGISTRY.models.values()].at(-1)!
  test('the fenced terminal row records the selected local model rather than its hosted preference',async()=>{
    const store=liveRunStore(),{wiring}=makeWiring({runStore:store})
    expect((await wiring.results.handle(terminalResult({intake_entry_id:store.intakeId,backend:'pi',effective_backend:'pi',effective_model:LOCAL_MODEL,preferred_model:'gpt-6.1-sol',preferred_effort:'high'}))).action).toBe('commented')
    expect(store.updates.at(-1)!.update).toMatchObject({status:'succeeded',model:LOCAL_MODEL,profile:'oneshot:pi:provider-default'})
  })

  test('the fenced terminal row preserves its signed Architect persona after model overflow',async()=>{
    const store=liveRunStore({profile:'oneshot:codex:high:architect'}),{wiring}=makeWiring({runStore:store})
    expect((await wiring.results.handle(terminalResult({intake_entry_id:store.intakeId,backend:'pi',effective_backend:'pi',effective_model:LOCAL_MODEL,preferred_model:'gpt-6.1-sol',preferred_effort:'high'}))).action).toBe('commented')
    expect(store.updates.at(-1)!.update).toMatchObject({status:'succeeded',model:LOCAL_MODEL,profile:'oneshot:pi:provider-default:architect'})
  })

  test('a result newer than the live intake still settles the live build', async () => {
    const live: { intakeId: string } = { intakeId: '' }
    const comments: string[] = []
    const updates: Array<Record<string, unknown>> = []
    const runStore: OneshotDispatcherRunStore = {
      async findByTask() { return { id: 4242, dispatch_message_id: live.intakeId } as never },
      async postComment(_taskId: number, _agent: string, content: string) { comments.push(content) },
      async update(_runId: number, update: Record<string, unknown>) { updates.push(update) },
    }
    const { wiring } = makeWiring({ runStore })
    const request = { taskId: 10481, projectId: 7, title: 'Rebuild the selector' }
    const a = await wiring.intake.submit(request)
    live.intakeId = a.ok === true ? a.id : ''

    expect((await wiring.results.handle(
      terminalResult({ entryId: '1700000000100-1', id: 'job-10481-a', status: 'done', exit: '0' }),
    )).action).toBe('commented')
    expect(updates).toHaveLength(1)
    expect(updates[0]).toMatchObject({ status: 'succeeded' })
    expect(comments).toHaveLength(1)
  })

  // #12024 r9 CR finding (MEDIUM): the await-timeout hook released the intake AFTER the run-row
  // update, so a persistently refused update (`agent_run_update_unfenced_refused`,
  // `claim_unrecoverable`) threw out of the hook first and the ledger was never released — while
  // the comment that had already posted told the operator the record was released and that moving
  // the ticket back pushes a fresh build. The documented recovery was a no-op on a live
  // dispatcher: the re-move read `duplicate: true` on every sweep, forever.
  test('a refused timeout update still releases the intake the comment promised', async () => {
    const clock = { now: 1_700_000_000_000 }
    const runStore = liveRunStore({ updateThrows: true })
    const { redis, wiring } = makeWiring({ runStore, now: () => clock.now })
    const request = { taskId: 10481, projectId: 7, title: 'Rebuild the selector' }
    await wiring.intake.submit(request)
    await wiring.awaitWatchdog.track({ taskId: 10481, dispatchedAt: clock.now - wiring.awaitWatchdog.timeoutMs - 1 })

    await wiring.awaitWatchdog.sweep()

    // The settle was refused, exactly the outage the comment is written for. Since r13 the fake
    // always reports a status, so the refusal lands on the FIRST write of the legal walk rather
    // than on the terminal write — what this test pins is that a refused settle of any shape
    // happens and the release ran ahead of it.
    expect(runStore.updateAttempts).toBeGreaterThan(0)
    expect(runStore.updates.every((row) => row.update.status !== 'succeeded')).toBe(true)
    const afterTimeout = await wiring.intake.submit(request)
    expect(afterTimeout.ok === true && afterTimeout.duplicate === false).toBe(true)
    expect(redis.intakeSpecs()).toHaveLength(2)
  })

  test('a persistently failing run-row update posts the timeout comment once, then retries only the update', async () => {
    const clock = { now: 1_700_000_000_000 }
    // A RETRYABLE refusal (taskboard 5xx). Since r13 a refusal a retry can never heal is logged
    // and the member dropped instead of re-armed, which is the other test below; this one still
    // pins the retry loop for the class that can heal.
    const runStore = liveRunStore({ updateThrows: true, failWith: 'agent_run_update_failed:500' })
    const { redis, wiring } = makeWiring({ runStore, now: () => clock.now })
    await wiring.awaitWatchdog.track({ taskId: 10481, dispatchedAt: clock.now - wiring.awaitWatchdog.timeoutMs - 1 })
    const sweepMs = 60_000

    for (let sweep = 0; sweep < 5; sweep += 1) {
      await wiring.awaitWatchdog.sweep()
      // The watchdog re-arms a failed hook at now + sweepMs; step the clock past that deadline.
      clock.now += sweepMs + 1
    }

    expect(runStore.comments).toHaveLength(1)
    expect(runStore.comments[0]).toContain('never reported back')
    // Five sweeps, five refused updates, ONE comment: the retry is the write, not the notice.
    expect(runStore.updateAttempts).toBe(5)
    expect(noticeMembers(redis)).toEqual(['taskboard:10481'])
    expect(redis.argsFor('EXPIRE')).toContainEqual([NOTICE_KEY, String(ONESHOT_COMMENTED_TTL_SEC_DEFAULT)])
  })

  test('a timeout comment that failed to post is retried on the next sweep', async () => {
    const clock = { now: 1_700_000_000_000 }
    const posted: string[] = []
    let refuse = true
    const runStore: OneshotDispatcherRunStore = {
      async findByTask() {
        return { id: 4242, dispatch_message_id: '1700000000000-1' } as never
      },
      async postComment(_taskId: number, _agent: string, content: string) {
        if (refuse) {
          refuse = false
          throw new Error('taskboard unreachable')
        }
        posted.push(content)
      },
      async update() { /* recorded elsewhere */ },
    }
    const { redis, wiring } = makeWiring({ runStore, now: () => clock.now })
    await wiring.awaitWatchdog.track({ taskId: 10481, dispatchedAt: clock.now - wiring.awaitWatchdog.timeoutMs - 1 })

    expect(await wiring.awaitWatchdog.sweep()).toBe(1)
    expect(posted).toHaveLength(0)
    expect(noticeMembers(redis)).toEqual([])
    expect(await wiring.awaitWatchdog.pendingCount()).toBe(0)

    clock.now += 60_001
    expect(await wiring.awaitWatchdog.sweep()).toBe(0)
    expect(posted).toHaveLength(1)
    expect(noticeMembers(redis)).toEqual(['taskboard:10481'])
  })

  /** Drive the real intake path over the wiring, the way main() attaches it to `deps`. */
  function wiringDeps(wiring: ReturnType<typeof createOneshotDispatcherWiring>, runs: unknown) {
    return {
      sender: { async send() { throw new Error('the queue owns the build, not the sender') } },
      runs,
      oneshot: { submit: (request: Parameters<typeof wiring.intake.submit>[0]) => wiring.intake.submit(request) },
      oneshotAwait: {
        track: (input: { taskId: number; intakeEntryId?: string | null; newBuild?: boolean }) =>
          wiring.awaitWatchdog.track(input),
      },
      oneshotNotices: { clear: (taskId: number) => wiring.timeoutNotices.clearNotice(taskId) },
    }
  }

  const REARM_EVENT = {
    event_id: 'tb-evt-10481-13',
    idempotency: { task_id: 10481, fire_generation: 13, event_id: 'tb-evt-10481-13' },
  }

  // #12024 r8 SA finding (MEDIUM): the notice marker was keyed on the ticket alone and nothing ever
  // removed it, so the round-7 "post it once" fix de-duplicated across episodes. The documented
  // recovery — re-move the ticket, get a new build — then produced NO comment at all when that
  // build also died, which is the failure this whole watchdog class exists to make visible.
  test('a second build that also never answers posts its own timeout comment', async () => {
    await withEnv({ TASKBOARD_DISPATCH_DELIVERY: 'oneshot-queue' }, async () => {
      const clock = { now: 1_700_000_000_000 }
      const runStore = liveRunStore()
      // statusEvent is project 2, so the base map has to cover the project the dispatch is for.
      const { redis, wiring } = makeWiring({
        runStore,
        now: () => clock.now,
        env: { TASKBOARD_DISPATCH_PROJECT_BASE_MAP: '2=release-01.09.26a' },
      })
      const deps = wiringDeps(wiring, runStore)

      await processTaskboardEvent(statusEvent(), deps)
      clock.now += wiring.awaitWatchdog.timeoutMs + 1
      await wiring.awaitWatchdog.sweep()
      const firstEpisode = runStore.comments.filter((line) => line.includes('never reported back'))
      expect(firstEpisode).toHaveLength(1)
      expect(noticeMembers(redis)).toEqual(['taskboard:10481'])

      // The remedy the comment itself recommends: Backlog -> In Progress, which arms a new build.
      clock.now += 60_000
      await processTaskboardEvent(statusEvent(REARM_EVENT), deps)
      expect(redis.intakeSpecs()).toHaveLength(2)
      expect(noticeMembers(redis)).toEqual([])

      clock.now += wiring.awaitWatchdog.timeoutMs + 1
      await wiring.awaitWatchdog.sweep()
      const secondEpisode = runStore.comments.filter((line) => line.includes('never reported back'))
      expect(secondEpisode).toHaveLength(2)
      expect(noticeMembers(redis)).toEqual(['taskboard:10481'])
    })
  })

  // The other side of the same scope: a DUPLICATE event is not a new episode, so it must not
  // release the marker either — otherwise the retry loop round 7 removed comes straight back.
  // Since r10 the timeout releases the intake of the generation that ACTUALLY timed out (the run
  // row names it), so after the second timeout the ledger is empty and nothing but the event-level
  // idempotency store keeps a redelivery of the same event from reading as a fresh re-move. That
  // store is what `main()` wires in production, so this drives the same shape: a duplicate
  // redelivery against a live marker, mid retry-loop.
  test('a duplicate intake during a failing retry loop does not re-post the notice', async () => {
    await withEnv({ TASKBOARD_DISPATCH_DELIVERY: 'oneshot-queue' }, async () => {
      const clock = { now: 1_700_000_000_000 }
      // Only the SETTLE is refused, and with a RETRYABLE class (taskboard 5xx) so the loop under
      // test stays a retry loop: a non-retryable refusal drops the await member instead (#12024
      // r13). Refusing every write would fail the `dispatching` claim before the intake is ever
      // pushed, and the test would be about a different outage.
      const runStore = liveRunStore({
        failOn: (update) => update.status === 'failed',
        failWith: 'agent_run_update_failed:500',
      })
      const { redis, wiring } = makeWiring({
        runStore,
        now: () => clock.now,
        env: { TASKBOARD_DISPATCH_PROJECT_BASE_MAP: '2=release-01.09.26a' },
      })
      const deps = { ...wiringDeps(wiring, runStore), idempotency: new MemoryIdempotencyStore() }
      const told = () => runStore.comments.filter((line) => line.includes('never reported back')).length

      await processTaskboardEvent(statusEvent(), deps)
      clock.now += wiring.awaitWatchdog.timeoutMs + 1
      await wiring.awaitWatchdog.sweep()
      expect(told()).toBe(1)
      expect(noticeMembers(redis)).toEqual(['taskboard:10481'])

      // The remedy the comment recommends, and the reason the release moved ahead of the update:
      // the re-move pushes a second build, and arming it releases the first episode's marker.
      clock.now += 60_000
      await processTaskboardEvent(statusEvent(REARM_EVENT), deps)
      expect(redis.intakeSpecs()).toHaveLength(2)
      expect(noticeMembers(redis)).toEqual([])

      clock.now += wiring.awaitWatchdog.timeoutMs + 1
      await wiring.awaitWatchdog.sweep()
      expect(told()).toBe(2)
      expect(noticeMembers(redis)).toEqual(['taskboard:10481'])

      // A redelivery of that same event now hits a ledger that still holds the second intake: it
      // is a duplicate, so nothing is pushed and the live marker is NOT released.
      clock.now += 60_001
      await processTaskboardEvent(statusEvent(REARM_EVENT), deps)
      expect(redis.intakeSpecs()).toHaveLength(2)
      expect(noticeMembers(redis)).toEqual(['taskboard:10481'])

      await wiring.awaitWatchdog.sweep()
      expect(told()).toBe(2)
      // Three refused settles across the loop, two notices: the retry is the write, never the
      // notice, and a duplicate never re-opens a notice that has already been told.
      expect(runStore.updates.filter((row) => row.update.status === 'failed')).toHaveLength(3)
    })
  })

  // #12024 r11 SA HIGH verification. Round 10 put the generation guard on the settle; this pins
  // the full two-episode shape the audit asked for: build #1's replayed result leaves build #2's
  // run row AND the ticket untouched, and build #2's own result then settles it.
  test('a replayed result leaves the live build alone and its own result still settles it', async () => {
    const live: { intakeId: string } = { intakeId: '' }
    const comments: string[] = []
    const updates: Array<Record<string, unknown>> = []
    const runStore: OneshotDispatcherRunStore = {
      async findByTask() { return { id: 4242, dispatch_message_id: live.intakeId } as never },
      async postComment(_taskId: number, _agent: string, content: string) { comments.push(content) },
      async update(_runId: number, update: Record<string, unknown>) { updates.push(update) },
    }
    const { wiring } = makeWiring({ runStore })
    const request = { taskId: 10481, projectId: 7, title: 'Rebuild the selector' }

    const one = await wiring.intake.submit(request)
    const intakeOne = one.ok === true ? one.id : ''
    expect(await wiring.intake.clearTask(10481, intakeOne)).toBe(true)
    const two = await wiring.intake.submit(request)
    const intakeTwo = two.ok === true ? two.id : ''
    live.intakeId = intakeTwo
    expect(intakeTwo).not.toBe(intakeOne)

    // Build #1's result is replayed after build #2 was armed. It is older than the intake the live
    // row names, so it may neither write that row nor speak for the ticket.
    expect(await wiring.results.handle(terminalResult({
      entryId: '1700000000001-9', id: 'job-10481-one', status: 'refused', reason: 'no capacity',
    }))).toEqual({ action: 'ignored', id: 'job-10481-one', reason: 'stale_generation' })
    expect(updates).toEqual([])
    expect(comments).toEqual([])

    // Build #2's real result - published after its own intake - settles the live row and is told.
    expect((await wiring.results.handle(terminalResult({
      entryId: '1700000000300-1', id: 'job-10481-two', status: 'done', exit: '0',
    }))).action).toBe('commented')
    expect(updates).toHaveLength(1)
    expect(updates[0]).toMatchObject({ status: 'succeeded', failure_class: null })
    expect(comments).toHaveLength(1)
  })

  // #12024 r12: the run row sits on `spawning` from the intake, and the live taskboard refuses
  // `spawning -> succeeded` with a 422 — that refusal was ticket #12100: no comment, and the
  // entry re-failing on every sweep. The settle now walks the row through the states the
  // machine allows: `running` first (fenced, same claim credentials), then the terminal.
  test('a spawning row settles done through running to succeeded, comment once', async () => {
    const runStore = liveRunStore({ status: 'spawning' })
    const logs: string[] = []
    const { redis, wiring } = makeWiring({ runStore, log: (line) => { logs.push(line) } })

    expect((await wiring.results.handle(terminalResult())).action).toBe('commented')
    // Exactly the two writes the state machine requires, in order — no direct terminal write
    // from `spawning`, nothing past the terminal.
    expect(runStore.updates.map((row) => row.update.status)).toEqual(['running', 'succeeded'])
    expect(runStore.updates[1]!.update).toEqual({ status: 'succeeded', failure_class: null, failure_detail: null })
    expect(runStore.status).toBe('succeeded')
    expect(runStore.comments).toHaveLength(1)
    expect(redis.pendingCount(ONESHOT_RESULTS_STREAM, ONESHOT_RESULTS_GROUP)).toBe(0)
    expect(logs.some((line) => line.startsWith('oneshot_result_run_settle_unrecoverable'))).toBe(false)
  })

  test('a spawning row settles timed_out through running to the timeout status', async () => {
    const runStore = liveRunStore({ status: 'spawning' })
    const { wiring } = makeWiring({ runStore })

    expect((await wiring.results.handle(terminalResult({ id: 'job-10481-timeout', status: 'timed_out' }))).action).toBe('commented')
    expect(runStore.updates.map((row) => row.update.status)).toEqual(['running', 'timeout'])
    expect(runStore.updates[1]!.update).toMatchObject({ status: 'timeout', failure_class: 'oneshot_timed_out' })
    expect(runStore.status).toBe('timeout')
    expect(runStore.comments).toHaveLength(1)
  })

  test('a spawning row settles cancelled and refused to their own terminal statuses', async () => {
    for (const [queueStatus, expected] of [
      ['cancelled', { status: 'cancelled', failure_class: 'oneshot_cancelled' }],
      ['refused', { status: 'failed', failure_class: 'oneshot_refused' }],
    ] as const) {
      const runStore = liveRunStore({ status: 'spawning' })
      const { wiring } = makeWiring({ runStore })
      expect((await wiring.results.handle(terminalResult({ id: `job-10481-${queueStatus}`, status: queueStatus }))).action).toBe('commented')
      expect(runStore.updates.map((row) => row.update.status)).toEqual(['running', expected.status])
      expect(runStore.updates[1]!.update).toMatchObject(expected)
      expect(runStore.status).toBe(expected.status)
      expect(runStore.comments).toHaveLength(1)
    }
  })

  // The crash shape: a dispatcher that died between the intake XADD and the `spawning` PATCH
  // leaves the row on `dispatching`. `findActiveRun` reaches it, and WHEN the write is reachable
  // (this process holds the claim, or `claim/recover` grants it) the settle walks the full legal
  // path to the terminal. In the crash itself the claim/recover tuple went out on the
  // `dispatching` PATCH as a placeholder (`oneshot:pending:<job id>` / `oneshot-queue:pending`)
  // the never-sent `spawning` PATCH would complete, so `recoverClaim` sends the request and the
  // server refuses the `dispatching` row on status grounds: the same settle is a NON-RETRYABLE
  // `agent_run_update_unfenced_refused`: one comment, one ACK, and the row named in the log — not
  // a sweep that re-fails forever (#12024 r13 CR finding 1).
  test('a dispatching row settles done through spawning and running to succeeded', async () => {
    const runStore = liveRunStore({ status: 'dispatching' })
    const { wiring } = makeWiring({ runStore })

    expect((await wiring.results.handle(terminalResult())).action).toBe('commented')
    expect(runStore.updates.map((row) => row.update.status)).toEqual(['spawning', 'running', 'succeeded'])
    expect(runStore.status).toBe('succeeded')
    expect(runStore.comments).toHaveLength(1)
  })

  // #12024 r13 CR finding 3: every state a settle can be asked to leave must walk legally. The
  // fake's map is the judge — an illegal step makes `handle` return `failed` — so this pins the
  // whole table, including `queued`, which reaches ONLY `dispatching` and used to get the direct
  // terminal write this PR exists to remove.
  test('every non-terminal row status walks only legal transitions to the terminal', async () => {
    for (const [status, expected] of [
      ['queued', ['dispatching', 'spawning', 'running', 'succeeded']],
      ['dispatching', ['spawning', 'running', 'succeeded']],
      ['spawning', ['running', 'succeeded']],
      ['running', ['succeeded']],
    ] as const) {
      const runStore = liveRunStore({ status })
      const { wiring } = makeWiring({ runStore })
      expect((await wiring.results.handle(terminalResult({ id: `job-10481-walk-${status}` }))).action).toBe('commented')
      expect(runStore.updates.map((row) => row.update.status)).toEqual([...expected])
      expect(runStore.status).toBe('succeeded')
      expect(runStore.comments).toHaveLength(1)
    }

    // The table itself, without the fake in the way: the chain is in the machine's order, and a
    // row already somewhere a terminal write reaches gets no walk at all.
    expect(oneshotRunSettleSteps(' QUEUED ')).toEqual(['dispatching', 'spawning', 'running'])
    expect(oneshotRunSettleSteps('dispatching')).toEqual(['spawning', 'running'])
    expect(oneshotRunSettleSteps('spawning')).toEqual(['running'])
    expect(oneshotRunSettleSteps('running')).toEqual([])
    expect(oneshotRunSettleSteps('succeeded')).toEqual([])
    expect(oneshotRunSettleSteps(null)).toEqual([])
  })

  // #12024 r12 / #12100, the dispatcher half of the "comment must not depend on a successful
  // settle forever" rule: whatever non-retryable 4xx the settle hits, the ticket gets exactly
  // one result comment and the entry is ACKed — the sweep must not re-fail it forever.
  // #12024 r13: this used to force the 422 with a `queued` row, which stopped being a forbidden
  // state the moment the walk covered it. The refusal is now scripted the way it happens live:
  // the taskboard rejects the terminal write on content, which no walk can make legal.
  test('a settle refused with 422 still posts exactly one comment and acks', async () => {
    const runStore = liveRunStore({
      status: 'spawning',
      failOn: (update) => update.status === 'succeeded',
      failWith: 'agent_run_update_failed:422',
    })
    const logs: string[] = []
    const { redis, wiring } = makeWiring({ runStore, log: (line) => { logs.push(line) } })

    expect((await wiring.results.handle(terminalResult())).action).toBe('commented')
    // The walk got as far as it legally could and stopped at the refusal; the ticket is told and
    // the entry is ACKed.
    expect(runStore.updates.map((row) => row.update.status)).toEqual(['running', 'succeeded'])
    expect(runStore.status).toBe('running')
    expect(runStore.comments).toHaveLength(1)
    expect(runStore.comments[0]).toContain('Agent-run settlement failed: `agent_run_update_failed:422`')
    expect(redis.pendingCount(ONESHOT_RESULTS_STREAM, ONESHOT_RESULTS_GROUP)).toBe(0)
    // Two loud lines by design: the dispatcher names the run row it could not move, the consumer
    // names the job and the error. Either alone would leave the operator without the other half.
    expect(logs.filter((line) => line.startsWith('oneshot_result_run_settle_unrecoverable task=10481 job=job-10481 run=4242'))).toHaveLength(1)
    expect(logs.some((line) => line.startsWith('oneshot_result_run_settle_unrecoverable task=10481 job=job-10481 error=agent_run_update_failed:422'))).toBe(true)

    // A redelivery of the same result must not re-comment.
    await wiring.results.handle(terminalResult())
    expect(runStore.comments).toHaveLength(1)
  })

  // #12024 r14 SA finding (MEDIUM), the dispatcher half. A 429 (rate limited) or a 409 (claim
  // conflict) is NOT the taskboard refusing the content of the write: `classifyAgentRunUpdateError`
  // in the dispatcher already names 409 `agent_run_claim_conflict`, under a docstring that says
  // these are the refusals a redelivery legitimately resolves. r13 classified every 4xx as
  // permanent, so a transient refusal ACKed the result, told the ticket "succeeded" and left the
  // run row on `running` — and in queue mode nothing else ever writes a terminal state. The
  // settle must fail the read (entry stays pending, nothing commented) and a later attempt must
  // settle and comment exactly once.
  test('a transient 429 or 409 settle refusal fails the read and settles once on retry', async () => {
    for (const status of ['429', '409']) {
      let refuse = true
      const runStore = liveRunStore({
        status: 'spawning',
        // Only the terminal write meets the transient refusal: the legal `running` step goes out
        // first, so this pins where the retry resumes rather than the whole walk failing.
        failOn: (update) => refuse && update.status === 'succeeded',
        failWith: `agent_run_update_failed:${status}`,
      })
      const logs: string[] = []
      const { wiring } = makeWiring({ runStore, log: (line) => { logs.push(line) } })

      expect((await wiring.results.handle(terminalResult({ id: `job-10481-transient-${status}` }))).action)
        .toBe('failed')
      expect(runStore.comments).toEqual([])
      expect(logs.some((line) => line.startsWith('oneshot_result_run_settle_unrecoverable'))).toBe(false)
      // The walk itself went out; only the write that met the transient refusal is retried.
      expect(runStore.updates.map((row) => row.update.status)).toEqual(['running', 'succeeded'])
      expect(runStore.status).toBe('running')

      // The rate limit lifts: the same result settles from where it stopped and comments once.
      refuse = false
      expect((await wiring.results.handle(terminalResult({ id: `job-10481-transient-${status}` }))).action)
        .toBe('commented')
      expect(runStore.status).toBe('succeeded')
      expect(runStore.comments).toHaveLength(1)
    }
  })

  // A row this process can neither fence nor recover (the claim lease lapsed on a row the
  // dispatcher never moved off `dispatching`): the settle throws a claim refusal, which a retry
  // can never heal either — every retry meets the same wall — so the comment still lands once.
  test('a settle the process cannot fence still posts the comment and acks', async () => {
    const runStore = liveRunStore({ status: 'spawning', updateThrows: true })
    const { redis, wiring } = makeWiring({ runStore })

    expect((await wiring.results.handle(terminalResult())).action).toBe('commented')
    expect(runStore.comments).toHaveLength(1)
    expect(redis.pendingCount(ONESHOT_RESULTS_STREAM, ONESHOT_RESULTS_GROUP)).toBe(0)
  })

  // The await-timeout writer takes the same legal path: a row stuck on `dispatching` reaches
  // its `failed` terminal through `spawning` and `running`, not by a direct write the machine
  // would refuse — which is the shape that used to leave the hook re-failing behind its notice.
  test('the await timeout settles a dispatching row through the legal path', async () => {
    const clock = { now: 1_700_000_000_000 }
    const runStore = liveRunStore({ status: 'dispatching' })
    const { redis, wiring } = makeWiring({ runStore, now: () => clock.now })
    const request = { taskId: 10481, projectId: 7, title: 'Rebuild the selector' }
    const first = await wiring.intake.submit(request)
    const firstId = first.ok === true ? first.id : ''
    await wiring.awaitWatchdog.track({
      taskId: 10481, intakeEntryId: firstId, dispatchedAt: clock.now - wiring.awaitWatchdog.timeoutMs - 1,
    })

    expect(await wiring.awaitWatchdog.sweep()).toBe(1)

    expect(runStore.updates.map((row) => row.update.status)).toEqual(['spawning', 'running', 'failed'])
    expect(runStore.status).toBe('failed')
    expect(runStore.updates[2]!.update).toMatchObject({ status: 'failed', failure_class: 'oneshot_no_result' })
    expect(runStore.comments.filter((line) => line.includes('never reported back'))).toHaveLength(1)
    // The release landed on the timed-out generation, so the re-move pushes a fresh build.
    const afterTimeout = await wiring.intake.submit(request)
    expect(afterTimeout.ok === true && afterTimeout.duplicate === false).toBe(true)
    expect(redis.intakeSpecs()).toHaveLength(2)
  })

  // #12024 r13 CR finding 1: the crash shape. A row on `dispatching` carries the claim/recover
  // tuple as a placeholder from the `dispatching` PATCH (`oneshot:pending:<job id>` /
  // `oneshot-queue:pending`), which the never-sent `spawning` PATCH would complete, so
  // `recoverClaim` sends the request and the server refuses the `dispatching` row on status
  // grounds: `TaskboardHttpRunStore.update` fails closed with
  // `agent_run_update_unfenced_refused`. r12 left that throw to the watchdog, which
  // re-armed the member at `now + sweepMs`: the ticket was retried every minute
  // forever, three list GETs plus one run GET each time, inside the 50-member scan window. The
  // notice is posted once, the intake is released, the row is named in the log, and the member is
  // dropped: the sweep stops.
  test('an unfenceable run row drops the await member instead of re-arming every sweep', async () => {
    const clock = { now: 1_700_000_000_000 }
    const runStore = liveRunStore({ status: 'dispatching', updateThrows: true })
    const logs: string[] = []
    const { redis, wiring } = makeWiring({ runStore, now: () => clock.now, log: (line) => { logs.push(line) } })
    await wiring.awaitWatchdog.track({
      taskId: 10481, dispatchedAt: clock.now - wiring.awaitWatchdog.timeoutMs - 1,
    })

    // The sweep FIRES the await and clears it: the hook returned instead of throwing.
    expect(await wiring.awaitWatchdog.sweep()).toBe(1)
    expect(await wiring.awaitWatchdog.pendingCount()).toBe(0)
    expect(runStore.comments.filter((line) => line.includes('never reported back'))).toHaveLength(1)
    expect(logs.filter((line) => line.startsWith(
      'oneshot_await_run_settle_unrecoverable task=10481 run=4242 error=agent_run_update_unfenced_refused',
    ))).toHaveLength(1)
    expect(logs.some((line) => line.startsWith('oneshot_await_hook_failed'))).toBe(false)

    // Later sweeps have nothing left to retry: no re-arm, no repeated GET storm.
    for (let sweep = 0; sweep < 3; sweep += 1) {
      clock.now += 60_001
      expect(await wiring.awaitWatchdog.sweep()).toBe(0)
    }
    expect(runStore.updateAttempts).toBe(1)
    expect(runStore.comments).toHaveLength(1)
  })

  test('the await timeout includes a sanitized 422 settlement failure and retries the combined notice', async () => {
    const clock = { now: 1_700_000_000_000 }
    const token = 'ghp_' + 'A'.repeat(36)
    const runStore = liveRunStore({ updateThrows: true, failWith: `agent_run_update_failed:422 ${token}` })
    const postComment = runStore.postComment.bind(runStore)
    let down = true
    runStore.postComment = async (taskId, agent, content) => {
      if (down) throw new Error('comment unavailable')
      await postComment(taskId, agent, content)
    }
    const { redis, wiring } = makeWiring({ runStore, now: () => clock.now })
    await wiring.awaitWatchdog.track({ taskId: 10481, dispatchedAt: clock.now - wiring.awaitWatchdog.timeoutMs - 1 })
    expect(await wiring.awaitWatchdog.sweep()).toBe(1)
    expect(await wiring.awaitWatchdog.pendingCount()).toBe(0)
    expect(runStore.comments).toHaveLength(0)
    down = false
    clock.now += 60_001
    const restarted = makeWiring({ redis, runStore, now: () => clock.now }).wiring
    expect(await restarted.awaitWatchdog.sweep()).toBe(0)
    expect(runStore.comments).toHaveLength(1)
    expect(runStore.comments[0]).toContain('never reported back')
    expect(runStore.comments[0]).toContain('Agent-run settlement failed: `agent_run_update_failed:422')
    expect(runStore.comments[0]).not.toContain(token)
    expect(runStore.comments[0]?.match(/Agent-run settlement failed/g)).toHaveLength(1)
    expect(await restarted.awaitWatchdog.pendingCount()).toBe(0)
  })

  test('timeout diagnostics discard partial JWT and URL userinfo tokens before redaction', async () => {
    for (const token of ['eyJ' + 'A'.repeat(2100) + '.payload.signature',
      'https://user:' + 'B'.repeat(2100) + '@host/path']) {
      const clock = { now: 1_700_000_000_000 }
      const runStore = liveRunStore({ updateThrows: true, failWith: `agent_run_update_failed:422 ${token}` })
      const { wiring } = makeWiring({ runStore, now: () => clock.now })
      await wiring.awaitWatchdog.track({ taskId: 10481, dispatchedAt: clock.now - wiring.awaitWatchdog.timeoutMs - 1 })
      expect(await wiring.awaitWatchdog.sweep()).toBe(1)
      expect(runStore.comments[0]).toContain('agent_run_update_failed:422')
      expect(runStore.comments[0]).not.toContain(token.slice(0, 60))
    }
  })

  for (const retire of [false, true]) test(`prepared timeout notices survive a newer active run (retire=${retire})`, async () => {
    const clock = { now: 1_700_000_000_000 }
    const runStore = liveRunStore()
    const postComment = runStore.postComment.bind(runStore)
    let down = true
    runStore.postComment = async (taskId, agent, content) => {
      if (down) throw new Error('comment unavailable')
      await postComment(taskId, agent, content)
    }
    const { redis, wiring } = makeWiring({ runStore, now: () => clock.now })
    const oldId = '1700000000001-1'
    const newId = '1700000000200-1'
    await wiring.awaitWatchdog.track({ taskId: 10481, intakeEntryId: oldId,
      dispatchedAt: clock.now - wiring.awaitWatchdog.timeoutMs - 1 })
    expect(await wiring.awaitWatchdog.sweep()).toBe(1)
    expect(await wiring.awaitWatchdog.pendingCount()).toBe(0)
    expect(runStore.status).toBe('failed')
    runStore.status = 'running'
    runStore.findByTask = async () => ({ id: 8888, status: 'running', dispatch_message_id: newId }) as never
    await wiring.awaitWatchdog.track({ taskId: 10481, intakeEntryId: newId, newBuild: retire })
    const attempts = runStore.updateAttempts
    down = false
    clock.now += 60_001
    const restarted = makeWiring({ redis, runStore, now: () => clock.now }).wiring
    await restarted.awaitWatchdog.sweep()
    expect(runStore.comments).toHaveLength(1)
    expect(runStore.comments[0]).toContain(oldId)
    expect(runStore.updateAttempts).toBe(attempts)
    expect(await restarted.awaitWatchdog.awaitingGenerations(10481)).toEqual([newId])
    await restarted.awaitWatchdog.sweep()
    expect(runStore.comments).toHaveLength(1)
  })

  test('a retryable timeout followed by a permanent refusal delivers a separate deduped diagnosis', async () => {
    const clock = { now: 1_700_000_000_000 }
    const runStore = liveRunStore()
    let status = '500'
    runStore.update = async () => { throw new Error(`agent_run_update_failed:${status}`) }
    const { redis, wiring } = makeWiring({ runStore, now: () => clock.now })
    await wiring.awaitWatchdog.track({ taskId: 10481, intakeEntryId: '1700000000001-1',
      dispatchedAt: clock.now - wiring.awaitWatchdog.timeoutMs - 1 })
    expect(await wiring.awaitWatchdog.sweep()).toBe(0)
    expect(runStore.comments).toHaveLength(1)
    status = '422'
    clock.now += 60_001
    const restarted = makeWiring({ redis, runStore, now: () => clock.now }).wiring
    expect(await restarted.awaitWatchdog.sweep()).toBe(1)
    expect(runStore.comments).toHaveLength(2)
    expect(runStore.comments[1]).toContain('agent_run_update_failed:422')
    expect(runStore.comments[1]).toContain('1700000000001-1')
    await restarted.awaitWatchdog.sweep()
    expect(runStore.comments).toHaveLength(2)
  })

  test('timeout diagnostic truncation never exposes a provider token prefix', async () => {
    const clock = { now: 1_700_000_000_000 }
    const first = 'ghp_' + 'A'.repeat(1953)
    const last = 'ghp_' + 'B'.repeat(36)
    const runStore = liveRunStore({ updateThrows: true, failWith: `agent_run_update_failed:422 ${first} ${last}` })
    const { wiring } = makeWiring({ runStore, now: () => clock.now })
    await wiring.awaitWatchdog.track({ taskId: 10481, dispatchedAt: clock.now - wiring.awaitWatchdog.timeoutMs - 1 })
    expect(await wiring.awaitWatchdog.sweep()).toBe(1)
    expect(runStore.comments).toHaveLength(1)
    expect(runStore.comments[0]).toContain('agent_run_update_failed:422')
    expect(runStore.comments[0]).not.toContain('ghp_')
  })

  test('a successful timeout settlement with a failed comment retries after restart without an active run', async () => {
    const clock = { now: 1_700_000_000_000 }
    const runStore = liveRunStore()
    const findByTask = runStore.findByTask.bind(runStore)
    runStore.findByTask = async (taskId) => runStore.status === 'failed' ? null : findByTask(taskId)
    const postComment = runStore.postComment.bind(runStore)
    let down = true
    runStore.postComment = async (taskId, agent, content) => {
      if (down) throw new Error('comment unavailable')
      await postComment(taskId, agent, content)
    }
    const { redis, wiring } = makeWiring({ runStore, now: () => clock.now })
    await wiring.awaitWatchdog.track({ taskId: 10481, intakeEntryId: '1700000000001-1',
      dispatchedAt: clock.now - wiring.awaitWatchdog.timeoutMs - 1 })
    expect(await wiring.awaitWatchdog.sweep()).toBe(1)
    expect(await wiring.awaitWatchdog.pendingCount()).toBe(0)
    expect(runStore.status).toBe('failed')
    expect(runStore.comments).toHaveLength(0)
    const attempts = runStore.updateAttempts
    down = false
    clock.now += 60_001
    const restarted = makeWiring({ redis, runStore, now: () => clock.now }).wiring
    expect(await restarted.awaitWatchdog.sweep()).toBe(0)
    expect(runStore.comments).toHaveLength(1)
    expect(runStore.updateAttempts).toBe(attempts)
    expect(runStore.comments[0]).toContain('never reported back')
  })

  // The other half of the same classification: a refusal a retry CAN heal still re-arms, so the
  // run row is not silently abandoned on a taskboard that is merely down.
  test('a retryable timeout write failure still re-arms the await', async () => {
    // 5xx, and the transient 4xx class r14 took out of the permanent bucket: a rate limit or a
    // claim conflict on the timeout write is retried on the next sweep, not written off.
    for (const status of ['500', '409', '429']) {
      const clock = { now: 1_700_000_000_000 }
      const runStore = liveRunStore({ status: 'spawning', updateThrows: true, failWith: `agent_run_update_failed:${status}` })
      const logs: string[] = []
      const { wiring } = makeWiring({ runStore, now: () => clock.now, log: (line) => { logs.push(line) } })
      await wiring.awaitWatchdog.track({
        taskId: 10481, dispatchedAt: clock.now - wiring.awaitWatchdog.timeoutMs - 1,
      })

      expect(await wiring.awaitWatchdog.sweep()).toBe(0)
      expect(await wiring.awaitWatchdog.pendingCount()).toBe(1)
      expect(logs.some((line) => line.startsWith(`oneshot_await_hook_failed:agent_run_update_failed:${status}`))).toBe(true)
      expect(logs.some((line) => line.startsWith('oneshot_await_run_settle_unrecoverable'))).toBe(false)
    }
  })

  // #12024 r11 SA finding (MEDIUM, dispatcher :2343). The await-timeout hook released the ledger
  // unconditionally whenever no run row survived, on the argument that nothing was left to name the
  // build. The MEMBER names one. With no member generation to compare against, the release used to
  // erase whatever the ledger held - including a live build's intake - and the next In-Progress
  // redelivery pushed a third intake onto a build that was already running.
  test('an await timeout with no run row and no named generation releases nothing', async () => {
    const clock = { now: 1_700_000_000_000 }
    const logs: string[] = []
    const runStore: OneshotDispatcherRunStore = {
      async findByTask() { return null as never },
      async postComment() { /* the notice lands; this test is about the ledger */ },
      async update() { /* no row to settle */ },
    }
    const { redis, wiring } = makeWiring({
      runStore, now: () => clock.now, log: (line) => { logs.push(line) },
    })
    const request = { taskId: 10481, projectId: 7, title: 'Rebuild the selector' }
    const first = await wiring.intake.submit(request)
    const intakeOne = first.ok === true ? first.id : ''
    expect(intakeOne).not.toBe('')
    // A bare member: armed without a generation, the way a pre-generation row reads.
    await wiring.awaitWatchdog.track({
      taskId: 10481, dispatchedAt: clock.now - wiring.awaitWatchdog.timeoutMs - 1,
    })

    await wiring.awaitWatchdog.sweep()

    expect(logs.some((line) => line.startsWith('oneshot_await_already_settled task=10481'))).toBe(true)
    expect(logs.some((line) => line.startsWith(
      'oneshot_intake_release_undetermined task=10481 reason=await_settled detail=member_names_no_generation',
    ))).toBe(true)
    // The ledger still holds the intake it was holding: an undetermined release is not a release.
    const again = await wiring.intake.submit(request)
    expect(again.ok === true && again.duplicate === true).toBe(true)
    expect(redis.intakeSpecs()).toHaveLength(1)
  })

  // The same branch with a named member: the release is compare-and-clear against the generation
  // that timed out, so a newer entry the ledger holds for a live build survives it.
  test('an await timeout with no run row releases only the generation that timed out', async () => {
    const clock = { now: 1_700_000_000_000 }
    const logs: string[] = []
    const runStore: OneshotDispatcherRunStore = {
      async findByTask() { return null as never },
      async postComment() {},
      async update() {},
    }
    const { redis, wiring } = makeWiring({
      runStore, now: () => clock.now, log: (line) => { logs.push(line) },
    })
    const request = { taskId: 10481, projectId: 7, title: 'Rebuild the selector' }
    const stale = await wiring.intake.submit(request)
    const staleId = stale.ok === true ? stale.id : ''
    await wiring.awaitWatchdog.track({
      taskId: 10481,
      intakeEntryId: staleId,
      dispatchedAt: clock.now - wiring.awaitWatchdog.timeoutMs - 1,
    })
    // A newer build is live: the ledger now holds ITS intake.
    expect(await wiring.intake.clearTask(10481, staleId)).toBe(true)
    const live = await wiring.intake.submit(request)
    const liveId = live.ok === true ? live.id : ''
    expect(liveId).not.toBe(staleId)

    await wiring.awaitWatchdog.sweep()

    expect(logs.some((line) => line.startsWith(
      `oneshot_intake_release_skipped task=10481 reason=await_settled expected=${staleId}`,
    ))).toBe(true)
    const again = await wiring.intake.submit(request)
    expect(again.ok === true && again.duplicate === true).toBe(true)
    expect(redis.intakeSpecs()).toHaveLength(2)
  })

  // #12024 r11 SA finding (MEDIUM, dispatcher :2397). The settle's "no run row" branch released
  // the ledger blind, and a result carries a RESULTS stream id, which cannot name the INTAKE entry
  // the ledger is blocking. With a live await armed for the ledger's own entry, that blind release
  // deleted the live build's intake and the next duplicate event pushed a third intake.
  test('a settled result with no run row never releases the intake under a live await', async () => {
    const logs: string[] = []
    const runStore: OneshotDispatcherRunStore = {
      async findByTask() { return null as never },
      async postComment() {},
      async update() {},
    }
    const { redis, wiring } = makeWiring({ runStore, log: (line) => { logs.push(line) } })
    const request = { taskId: 10481, projectId: 7, title: 'Rebuild the selector' }

    const one = await wiring.intake.submit(request)
    const intakeOne = one.ok === true ? one.id : ''
    expect(await wiring.intake.clearTask(10481, intakeOne)).toBe(true)
    const two = await wiring.intake.submit(request)
    const intakeTwo = two.ok === true ? two.id : ''
    // Build #2 is live and bounded; the ledger holds its intake.
    await wiring.awaitWatchdog.track({ taskId: 10481, intakeEntryId: intakeTwo })
    expect(redis.zMembers(AWAIT_KEY).map(([member]) => member)).toEqual([`taskboard:10481:${intakeTwo}`])

    // Build #1's result surfaces. It cannot answer build #2, and there is no run row to settle.
    expect((await wiring.results.handle(terminalResult({
      entryId: '1700000000001-9', id: 'job-10481-one', status: 'done', exit: '0',
    }))).action).toBe('commented')

    expect(logs.some((line) => line.startsWith(
      `oneshot_intake_release_undetermined task=10481 reason=result_already_settled detail=await_still_armed entry=${intakeTwo}`,
    ))).toBe(true)
    // The live build's intake survived: no third intake slips in behind a result that is not its own.
    const again = await wiring.intake.submit(request)
    expect(again.ok === true && again.duplicate === true).toBe(true)
    expect(redis.intakeSpecs()).toHaveLength(2)
  })

  // #12024 r11 SA finding (MEDIUM, queue :432). The notice ledger received the same SET -> sorted
  // set rewrite that round 8 versioned on its sibling key, but kept the old name. A bus still
  // holding the SET answered WRONGTYPE on both the read and the write, both of which fail open, so
  // the once-per-episode control was silently OFF and the watchdog re-posted the same notice on
  // every sweep for as long as the run-row update kept failing.
  test('a legacy SET at the unversioned notice key still posts the timeout notice once', async () => {
    const clock = { now: 1_700_000_000_000 }
    const runStore = liveRunStore({ updateThrows: true })
    const { redis, wiring } = makeWiring({ runStore, now: () => clock.now })
    // Exactly what the earlier rounds of this series left on the shared bus.
    await redis.send('SADD', [LEGACY_NOTICE_KEY, 'taskboard:10481'])
    await wiring.awaitWatchdog.track({
      taskId: 10481, dispatchedAt: clock.now - wiring.awaitWatchdog.timeoutMs - 1,
    })

    for (let sweep = 0; sweep < 5; sweep += 1) {
      await wiring.awaitWatchdog.sweep()
      clock.now += 60_001
    }

    expect(runStore.comments.filter((line) => line.includes('never reported back'))).toHaveLength(1)
    // The marker landed on the versioned key, and the stale SET was left exactly as found.
    expect(noticeMembers(redis)).toEqual(['taskboard:10481'])
    expect(redis.setMembers(LEGACY_NOTICE_KEY)).toEqual(['taskboard:10481'])
  })

  // #12024 r11 SA finding (LOW, dispatcher :1266). `newBuild` came from the per-process intake
  // ledger, so a redelivery handled by a fresh process read `duplicate: false` for a ticket that
  // already had a build in flight and retired that build's await, re-anchoring the bound 510
  // minutes forward on a ticket where the queue's own durable claim drops the intake and no new
  // build exists at all. "New build" is now taken from the durable run row.
  test('a fresh process never retires a generation the run row still reports as live', async () => {
    await withEnv({ TASKBOARD_DISPATCH_DELIVERY: 'oneshot-queue' }, async () => {
      const clock = { now: 1_700_000_000_000 }
      const redis = new FakeStreamRedis()
      const env = { TASKBOARD_DISPATCH_PROJECT_BASE_MAP: '2=release-01.09.26a' }
      const firstStore = liveRunStore({ createStatus: 'dispatching' })
      const first = makeWiring({ redis, runStore: firstStore, now: () => clock.now, env })

      await processTaskboardEvent(statusEvent(), wiringDeps(first.wiring, firstStore))
      const armed = redis.zMembers(AWAIT_KEY)
      expect(armed).toEqual([['taskboard:10481:1700000000001-1', clock.now + ONESHOT_ANSWER_TIMEOUT_MS_DEFAULT]])
      // A notice from an earlier episode is on the ledger. An unproven build is not a new episode.
      await first.wiring.timeoutNotices.markPosted(10481)
      expect(noticeMembers(redis)).toEqual(['taskboard:10481'])

      // A FRESH dispatcher over the same bus: its in-memory ledger died with the first one, so the
      // redelivery reads `duplicate: false` against a run row that still says `dispatching`.
      clock.now += 60_000
      const secondStore = liveRunStore({ createStatus: 'dispatching' })
      const second = makeWiring({ redis, runStore: secondStore, now: () => clock.now, env })
      await processTaskboardEvent(statusEvent(REARM_EVENT), wiringDeps(second.wiring, secondStore))

      // The live generation's bound is untouched: no retire, no re-anchor, no deferred watchdog.
      expect(redis.zMembers(AWAIT_KEY)).toContainEqual(armed[0])
      // The earlier episode's notice marker survived, because nothing proved a new episode started.
      expect(noticeMembers(redis)).toEqual(['taskboard:10481'])
      // And the ticket is not promised a build that the queue is going to drop.
      expect(secondStore.comments.some((line) => line.includes('already queued'))).toBe(true)
      expect(secondStore.comments.some((line) => line.includes('Queued for the one-shot build queue.'))).toBe(false)
    })
  })
})

// #12024 r13 CR finding 4: the production half of the r12 fix had no test at all — deleting
// `dispatching` from the lookup left every suite green, so neither the added status nor the
// documented precedence was pinned. Both are asserted here against the scripted-HTTP harness,
// because the crash shape only matters if the lookup reaches it, and reaching it LAST is what
// keeps a live build from being shadowed by an older crashed row of the same ticket.
describe('taskboard run lookup status list and precedence (#12024 r13)', () => {
  const runRow = (id: number, status: string) => ({ id, task_id: 10481, status })
  const paths = (calls: Array<{ url: string }>) => calls.map((call) => call.url.replace('http://taskboard.local', ''))

  test('findByTask queries spawning, then running, then dispatching, and finds the crash shape last', async () => {
    const { calls, result, error } = await withClaimFetch(
      [
        { status: 200, body: { items: [] } },
        { status: 200, body: { items: [] } },
        { status: 200, body: { items: [runRow(77, 'dispatching')] } },
      ],
      (store) => store.findByTask(10481),
    )

    expect(error).toBe('')
    expect(result?.id).toBe(77)
    expect(paths(calls)).toEqual([
      '/api/agent-runs?status=spawning&limit=200',
      '/api/agent-runs?status=running&limit=200',
      '/api/agent-runs?status=dispatching&limit=200',
    ])
  })

  test('a live spawning row wins over the dispatching crash shape and the last query never runs', async () => {
    const { calls, result, error } = await withClaimFetch(
      [{ status: 200, body: { items: [runRow(88, 'spawning')] } }],
      (store) => store.findByTask(10481),
    )

    expect(error).toBe('')
    expect(result?.id).toBe(88)
    // One query, not three: `dispatching` is LAST by design, so a live build is never shadowed.
    expect(paths(calls)).toEqual(['/api/agent-runs?status=spawning&limit=200'])
  })

  test('a running row is preferred over a dispatching row for the same task', async () => {
    const { calls, result, error } = await withClaimFetch(
      [
        { status: 200, body: { items: [] } },
        { status: 200, body: { items: [runRow(99, 'running')] } },
      ],
      (store) => store.findByTask(10481),
    )

    expect(error).toBe('')
    expect(result?.id).toBe(99)
    expect(paths(calls)).toHaveLength(2)
  })
})


describe('transactional comment client contract',()=>{
  test('response loss retries the same stable operation key and body',async()=>{
    const original=globalThis.fetch, bodies:string[]=[], keys:string[]=[], comments=new Map<string,string>()
    let lose=true
    globalThis.fetch=(async(_url,init)=>{
      const headers=new Headers(init?.headers),key=headers.get('Idempotency-Key')!,body=String(init?.body)
      expect(key).toMatch(/^[a-f0-9]{64}$/);keys.push(key);bodies.push(body)
      if(!comments.has(key))comments.set(key,body)
      if(lose){lose=false;throw Error('response lost after commit')}
      return new Response(JSON.stringify({id:42}),{status:200,headers:{'Idempotency-Key':key}})
    }) as typeof fetch
    try {
      const store=new TaskboardHttpRunStore('http://fixture','fixture-token')
      await expect(store.postComment(10481,'taskboard-dispatcher','Accepted intake',undefined,'intake:1-0')).rejects.toThrow()
      await store.postComment(10481,'taskboard-dispatcher','Accepted intake',undefined,'intake:1-0')
      expect(keys[0]).toBe(keys[1]);expect(bodies[0]).toBe(bodies[1]);expect(comments.size).toBe(1)
      await store.postComment(10481,'taskboard-dispatcher','Other generation',undefined,'intake:2-0')
      expect(keys[2]).not.toBe(keys[0]);expect(comments.size).toBe(2)
    }finally{globalThis.fetch=original}
  })
  test('a managed consumer refuses a backend without comment idempotency',async()=>{
    const original=globalThis.fetch
    globalThis.fetch=(async()=>new Response(JSON.stringify({status:'ok'}),{status:200})) as typeof fetch
    try {
      const store=new TaskboardHttpRunStore('http://fixture','fixture-token')
      await expect(store.verifyCommentIdempotency()).rejects.toThrow('task_comment_idempotency_unsupported')
      globalThis.fetch=(async()=>new Response(JSON.stringify({capabilities:{comment_idempotency:{schema:'taskboard.comment-idempotency.v1',header:'Idempotency-Key',key_format:'sha256-lower-hex'}}}),{status:200})) as typeof fetch
      await store.verifyCommentIdempotency()
    }finally{globalThis.fetch=original}
  })
})


test('a verified backend must echo its accepted comment key',async()=>{
 const original=globalThis.fetch
 globalThis.fetch=(async(url,init)=>new Response(JSON.stringify(String(url).endsWith('/api/health')?{capabilities:{comment_idempotency:{schema:'taskboard.comment-idempotency.v1',header:'Idempotency-Key',key_format:'sha256-lower-hex'}}}:{id:1}),{status:200})) as typeof fetch
 try {
  const store=new TaskboardHttpRunStore('http://fixture','fixture-token');await store.verifyCommentIdempotency()
  await expect(store.postComment(10481,'taskboard-dispatcher','Fixture',undefined,'result:1')).rejects.toThrow('task_comment_idempotency_echo_missing')
  globalThis.fetch=(async(_url,init)=>new Response('{"id":1}',{status:200,headers:{'Idempotency-Key':new Headers(init?.headers).get('Idempotency-Key')!}})) as typeof fetch
  await store.postComment(10481,'taskboard-dispatcher','Fixture',undefined,'result:1')
 }finally{globalThis.fetch=original}
})


describe('Daybreak review dispatch and original-job verdict deduplication', () => {
  test('only the configured security review target receives the intent', () => {
    const previous=process.env.TASKBOARD_DISPATCH_REVIEW_AGENT_ID_SECURITY_AUDITOR
    process.env.TASKBOARD_DISPATCH_REVIEW_AGENT_ID_SECURITY_AUDITOR='fixture-auditor'
    try {
      const source=reviewRequestEvent()
      const event={...source,payload:{...source.payload,role_key:'security-auditor',review_request:{...(source.payload as any).review_request,role_key:'security-auditor'}}}
      const route=routeTaskboardEvent(event)
      expect(route.action).toBe('dispatch');if(route.action!=='dispatch')throw new Error('route')
      const job=buildCodexJobRequest(route.dispatch,{cwd:process.cwd(),securityReviewProgram:'daybreakBlue'})
      expect(job.security_review).toEqual({purpose:'internal-security-review',program:'daybreakBlue'})
      expect(job.sandbox).toBe('read-only')
      expect(buildCodexJobRequest(route.dispatch,{cwd:process.cwd()}).security_review).toBeUndefined()
      const foreign={...route.dispatch,target_agent_id:'foreign'}
      expect(buildCodexJobRequest(foreign,{cwd:process.cwd(),securityReviewProgram:'daybreakBlue'}).security_review).toBeUndefined()
      expect(buildCodexJobRequest(source,{cwd:process.cwd(),securityReviewProgram:'daybreakBlue'}).security_review).toBeUndefined()
      expect(buildCodexJobRequest(statusEvent(),{cwd:process.cwd(),securityReviewProgram:'daybreakBlue'}).security_review).toBeUndefined()
    } finally {if(previous===undefined)delete process.env.TASKBOARD_DISPATCH_REVIEW_AGENT_ID_SECURITY_AUDITOR;else process.env.TASKBOARD_DISPATCH_REVIEW_AGENT_ID_SECURITY_AUDITOR=previous}
  })
  test('two concurrent completions for one original review submit one verdict', async () => {
    let submitted=0
    const handler=new TaskboardReplyHandler({runs:{async createOrReuse(){return null},async update(){},async submitReview(_id,_role,submission){submitted++;await Bun.sleep(5);return {action:'submitted',verdict:submission.verdict}}}})
    handler.track({corr:'message',job_id:'tb-review-1-2',thread_key:'taskboard:task:1:review:security-auditor:2',event_id:'event',task_id:1,agent_run_id:3,target:'fixture-auditor',review_request_id:2,review_role_key:'security-auditor',review_commitless:true})
    const body=JSON.stringify({schema:'codex.job.completed.v1',job_id:'tb-review-1-2',status:'completed',output:JSON.stringify({taskboard_review_result:{verdict:'APPROVE',findings_md:'Evidence recorded'}}),security_review_retry:{original_job_id:'tb-review-1-2',retry_job_id:'local-retry',attempt:1}})
    const attrs={feed:'a2a',kind:'direct',from:'fixture-auditor',type:'reply',corr:'message',thread:'taskboard:task:1:review:security-auditor:2'}
    const results=await Promise.all([handler.handleInbound(body,attrs),handler.handleInbound(body,attrs)])
    expect(submitted).toBe(1);expect(results.map(r=>r.action)).toEqual(['updated','ignored'])
  })
})

describe('verdict owner binding wiring (ticket 14643)', () => {
  const REPO = 'example-team/example-analysis'
  const PR_URL = `https://forgejo.local/${REPO}/pulls/77`
  const QUEUE_ENV: Record<string, string | undefined> = {
    TASKBOARD_DISPATCH_ONESHOT_REDIS_URL: 'redis://192.0.2.45:16379',
    FORGEJO_URL: 'https://forgejo.local',
  }

  /** A run store whose only verdict seam is the server record's enrolled assignment. */
  function verdictRunStore(assignment: string | null) {
    const comments: string[] = []
    const store = {
      async createOrReuse() { return null },
      async findByTask() { return null },
      async postComment(_taskId: number, _agent: string, content: string) { comments.push(content) },
      async getTaskVerdictAssignment() { return assignment },
    }
    return { comments, store: store as unknown as TaskboardRunStore }
  }

  /** The accepted intake receipt a real dispatcher's ledger would hold, in the ledger's own key format. */
  async function seedIntakeReceipt(redis: FakeStreamRedis, entryId = '1700000000000-1') {
    const receipt = {
      id: entryId,
      spec: {
        idempotency_key: oneshotIdempotencyKey(10481), task: '10481', repo: REPO,
        base: 'release-01.09.26a', branch: 'feat/10481-x', prompt: 'Build it.', endpoint: 'east', priority: 50,
      },
      prompt: { truncated: false, note: '' },
    }
    await redis.send('SET', [`oneshot:taskboard:intake:v2:receipt:${oneshotIdempotencyKey(10481)}:${entryId}`, JSON.stringify(receipt), 'EX', '2592000'])
  }

  /** The native PR read: an open, unmerged, non-draft PR whose base repo is the canonical repo. */
  function mockForgejoFetch(open = true, branch = 'feat/10481-x') {
    return (async (url: any) => {
      if (!String(url).includes(`/api/v1/repos/${REPO}/pulls/77`)) throw new Error(`unexpected fetch ${String(url)}`)
      return Response.json({
        state: open ? 'open' : 'closed', draft: false,
        head: { sha: 'a'.repeat(40), ref: branch, repo: { full_name: REPO } },
        base: { ref: 'release-01.09.26a', repo: { full_name: REPO } },
      })
    }) as unknown as typeof fetch
  }

  function terminalResult(overrides: Record<string, string> = {}) {
    return {
      entryId: '1700000000100-1',
      id: 'job-10481',
      status: 'done',
      exit: '0',
      requester: ONESHOT_REQUESTER,
      idempotency_key: oneshotIdempotencyKey(10481),
      pr: PR_URL,
      intake_entry_id: '1700000000000-1',
      ...overrides,
    } as Parameters<OneshotResultsConsumer['handle']>[0]
  }

  test('without the verdict environment the wiring leaves the result path unchanged', () => {
    const redis = new FakeStreamRedis()
    const { store } = verdictRunStore('agent-codex-1')
    const logs: string[] = []
    createOneshotDispatcherWiring({ env: { ...QUEUE_ENV }, runStore: store, clientFactory: () => redis, log: (l) => logs.push(l) })
    expect(logs.some((l) => l.startsWith('verdict_binding'))).toBe(false)
  })

  test('a PR on a different branch of the same repository cannot consume the intake binding', async () => {
    const redis = new FakeStreamRedis()
    const { store } = verdictRunStore('agent-codex-1')
    await seedIntakeReceipt(redis)
    const originalFetch = globalThis.fetch
    globalThis.fetch = mockForgejoFetch(true, 'feat/another-task')
    try {
      const wiring = createOneshotDispatcherWiring({
        env: { ...QUEUE_ENV, TASKBOARD_DISPATCH_VERDICT_ENVIRONMENT: 'dev' },
        runStore: store, clientFactory: () => redis,
      })
      await wiring.results.handle(terminalResult())
      expect(await redis.send('GET', [`a2a:verdict:binding:dev:${REPO}|77`])).toBeNull()
    } finally {
      globalThis.fetch = originalFetch
    }
  })

  test('the wired producer registers the verified assignment of a delegated publication into the queue key space', async () => {
    const redis = new FakeStreamRedis()
    const { store, comments } = verdictRunStore('agent-codex-1')
    const logs: string[] = []
    await seedIntakeReceipt(redis)
    const originalFetch = globalThis.fetch
    globalThis.fetch = mockForgejoFetch(true)
    try {
      const wiring = createOneshotDispatcherWiring({
        env: { ...QUEUE_ENV, TASKBOARD_DISPATCH_VERDICT_ENVIRONMENT: 'dev' },
        runStore: store, clientFactory: () => redis, log: (l) => logs.push(l),
      })
      expect(logs).toContain('verdict_binding_wired environment=dev')
      const settled = await wiring.results.handle(terminalResult())
      expect(settled.action).toBe('commented')
      expect(comments).toHaveLength(1)
      // The binding landed in the SAME durable key space the production verdict consumer reads:
      // environment + canonical repository + PR -> the task's authorized enrolled assignment.
      const raw = await redis.send('GET', [`a2a:verdict:binding:dev:${REPO}|77`])
      const record = JSON.parse(String(raw))
      expect(record.binding.originAgentId).toBe('agent-codex-1')
      expect(record.binding.source).toBe('delegated')
      expect(record.binding.ticket).toBe('10481')
      expect(record.binding.revision).toBe(1)
      expect(logs.some((l) => l.includes('oneshot_result_verdict_binding') && l.includes('outcome=registered'))).toBe(true)
      // A redelivery of the same result is deduped: the producer does not run twice.
      const replay = await wiring.results.handle(terminalResult())
      expect(replay.action).toBe('ignored')
      expect(logs.filter((l) => l.includes('oneshot_result_verdict_binding task=')).length).toBe(1)
    } finally {
      globalThis.fetch = originalFetch
    }
  })

  test('unknown assignment provenance is a visible durable blocker, never a delivery', async () => {
    const redis = new FakeStreamRedis()
    const { store } = verdictRunStore(null)
    const logs: string[] = []
    await seedIntakeReceipt(redis)
    const originalFetch = globalThis.fetch
    globalThis.fetch = mockForgejoFetch(true)
    try {
      const wiring = createOneshotDispatcherWiring({
        env: { ...QUEUE_ENV, TASKBOARD_DISPATCH_VERDICT_ENVIRONMENT: 'dev' },
        runStore: store, clientFactory: () => redis, log: (l) => logs.push(l),
      })
      const settled = await wiring.results.handle(terminalResult())
      expect(settled.action).toBe('commented')
      expect(logs.some((l) => l.includes('outcome=blocked_assignment_unknown'))).toBe(true)
      const blocker = await redis.send('GET', [`a2a:verdict:unbound:dev:${REPO}|77`])
      expect(JSON.parse(String(blocker)).kind).toBe('owner_ambiguous')
      // No binding exists: the consumer will never guess a delivery for this PR.
      expect(await redis.send('GET', [`a2a:verdict:binding:dev:${REPO}|77`])).toBeNull()
    } finally {
      globalThis.fetch = originalFetch
    }
  })

  test('a result whose PR names another repository than the accepted receipt blocks: result fields are never trusted', async () => {
    const redis = new FakeStreamRedis()
    const { store } = verdictRunStore('agent-codex-1')
    const logs: string[] = []
    await seedIntakeReceipt(redis)
    const originalFetch = globalThis.fetch
    let forgedFetch = 0
    globalThis.fetch = (async (url: any) => {
      forgedFetch += 1
      throw new Error(`must not read a forged PR url: ${String(url)}`)
    }) as unknown as typeof fetch
    try {
      const wiring = createOneshotDispatcherWiring({
        env: { ...QUEUE_ENV, TASKBOARD_DISPATCH_VERDICT_ENVIRONMENT: 'dev' },
        runStore: store, clientFactory: () => redis, log: (l) => logs.push(l),
      })
      const settled = await wiring.results.handle(terminalResult({ pr: 'https://forgejo.local/forged/repo/pulls/77' }))
      expect(settled.action).toBe('commented')
      expect(logs.some((l) => l.includes('outcome=blocked_repo_mismatch'))).toBe(true)
      // The forged URL was never read from Forgejo and nothing was bound anywhere.
      expect(forgedFetch).toBe(0)
      expect(await redis.send('GET', [`a2a:verdict:binding:dev:${REPO}|77`])).toBeNull()
      expect(await redis.send('GET', [`a2a:verdict:binding:dev:forged/repo|77`])).toBeNull()
    } finally {
      globalThis.fetch = originalFetch
    }
  })

  test('legacy intake (no intake entry id) keeps the comment path and writes no binding or blocker', async () => {
    const redis = new FakeStreamRedis()
    const { store, comments } = verdictRunStore('agent-codex-1')
    const logs: string[] = []
    const originalFetch = globalThis.fetch
    globalThis.fetch = mockForgejoFetch(true)
    try {
      const wiring = createOneshotDispatcherWiring({
        env: { ...QUEUE_ENV, TASKBOARD_DISPATCH_VERDICT_ENVIRONMENT: 'dev' },
        runStore: store, clientFactory: () => redis, log: (l) => logs.push(l),
      })
      const settled = await wiring.results.handle(terminalResult({ intake_entry_id: '' }))
      expect(settled.action).toBe('commented')
      expect(comments).toHaveLength(1)
      expect(logs.some((l) => l.includes('outcome=blocked_receipt_unavailable'))).toBe(true)
      expect(await redis.send('GET', [`a2a:verdict:binding:dev:${REPO}|77`])).toBeNull()
      expect(await redis.send('GET', [`a2a:verdict:unbound:dev:${REPO}|77`])).toBeNull()
    } finally {
      globalThis.fetch = originalFetch
    }
  })
})
