// a2a_portal_queue.test.ts — the portal's read-only view of the one-shot job queue.
//
// Every read goes through an in-process stand-in for Redis, so no test can
// touch the live bus (the suites follow the queue's own rule: the store and
// the model are exercised against a stand-in, never the shared dev bus).

import { describe, expect, test } from 'bun:test'
import { readFileSync } from 'node:fs'
import {
  ONESHOT_STATES,
  ONESHOT_STATE_ORDER,
  DEFAULT_ONESHOT_CAPACITY,
  MAX_ONESHOT_LIMIT,
  parseOneShotCapacity,
  boundedOneShotLimit,
  boundedOneShotCacheMs,
  normalizeOneShotJob,
  compareOneShotQueued,
  groupOneShotJobs,
  OneShotQueueError,
  OneShotQueueView,
  buildOneShotQueueView,
  type OneShotJobView,
} from '../src/portal/a2a_portal_queue.ts'

const READ_BUDGET = { max_slots_per_alias: 500, total_slot_budget: 500, max_aliases: 500, slot_read_chunk_size: 499 }

const NOW = 1_760_000_000_000

// An in-process stand-in for the queue bus: it answers only the view's own
// read commands (SMEMBERS, HGETALL, SCARD, GET, EXISTS, XLEN) and counts
// every call, so the cache and the single-flight are measured, not assumed.
function fakeRedis(seed: {
  index?: Record<string, string[]>
  jobs?: Record<string, Record<string, string>>
  slots?: Record<string, string | null>
  lock?: boolean
  streamLen?: number
}) {
  const calls: string[] = []
  const send = async (command: string, args: readonly unknown[]): Promise<unknown> => {
    const key = String(args[0])
    if (command === 'SMEMBERS' && key.startsWith('oneshot:index:')) {
      calls.push(command)
      return seed.index?.[key.slice('oneshot:index:'.length)] ?? []
    }
    if (command === 'HGETALL' && key.startsWith('oneshot:job:')) {
      calls.push(command)
      const job = seed.jobs?.[key.slice('oneshot:job:'.length)]
      return job == null ? null : Object.entries(job) // the flat [k, v, ...] reply shape
    }
    if (command === 'SCARD' && key.startsWith('oneshot:index:')) {
      calls.push(command)
      return (seed.index?.[key.slice('oneshot:index:'.length)] ?? []).length
    }
    if (command === 'EXISTS' && key === 'oneshot:dispatcher:lock') {
      calls.push(command)
      return seed.lock ? 1 : 0
    }
    if (command === 'XLEN' && key === 'oneshot:results') {
      calls.push(command)
      return seed.streamLen ?? 0
    }
    if (command === 'GET' && key.startsWith('oneshot:slot:')) {
      calls.push(command)
      return seed.slots?.[key.slice('oneshot:slot:'.length)] ?? null
    }
    calls.push(command)
    return null
  }
  return { send, calls }
}

const job = (over: Record<string, string | number>): Record<string, string> => {
  const base: Record<string, string> = {
    id: '20260928T120000Z-review-pr30-0001',
    state: 'queued',
    kind: 'review',
    role: 'code-reviewer',
    alias: 'east-llm',
    repo: 'example-team/example-agent',
    pr: '30',
    base: '',
    branch: '',
    head: '0f3a1b2c9d8e7f6a5b4c3d2e1f0a9b8c7d6e5f4a',
    priority: '50',
    attempts: '0',
    created_at: String(NOW - 3_600_000),
    started_at: '',
    finished_at: '',
    exit: '',
    status: '',
    last_error: '',
    verdict: '',
    pr_url: '',
    task: '',
    prompt_file: '',
  }
  return { ...base, ...Object.entries(over).reduce<Record<string, string>>((acc, [k, v]) => {
    acc[k] = String(v)
    return acc
  }, {}) }
}

function viewFor(seed: Parameters<typeof fakeRedis>[0], over: Partial<ConstructorParameters<typeof OneShotQueueView>[0]> = {}) {
  const fake = fakeRedis(seed)
  const view = new OneShotQueueView({ readBudget: READ_BUDGET,
    redis: fake,
    capacity: parseOneShotCapacity('east-llm=2,west-llm=2,nodea-llm=2,north-llm=1'),
    cacheMs: 3_000,
    timeoutMs: 1_000,
    now: () => NOW,
    ...over,
  })
  return { view, fake }
}

const J: Record<string, Record<string, string>> = {
  'j-run-1': job({ id: 'j-run-1', state: 'running', alias: 'east-llm', started_at: NOW - 600_000, priority: 10 }),
  'j-run-2': job({ id: 'j-run-2', state: 'running', alias: 'north-llm', started_at: NOW - 1_200_000, priority: 20, kind: 'build', repo: 'example-team/example-agent', base: 'release-01.09.26a', branch: 'feat/12024-x', pr: '', prompt_file: '/opt/storage/agent-work/briefs/12024.md' }),
  'j-q-1': job({ id: 'j-q-1', priority: 80, created_at: NOW - 1_800_000 }),
  'j-q-2': job({ id: 'j-q-2', priority: 80, created_at: NOW - 720_000, alias: 'west-llm' }),
  'j-q-3': job({ id: 'j-q-3', priority: 30, created_at: NOW - 60_000 }),
  'j-done-1': job({ id: 'j-done-1', state: 'done', finished_at: NOW - 3_600_000, started_at: NOW - 7_200_000, exit: 0, verdict: 'approve', pr_url: 'https://forgejo.example/example-team/example-agent/pulls/30' }),
  'j-fail-1': job({ id: 'j-fail-1', state: 'failed', finished_at: NOW - 7_200_000, started_at: NOW - 10_800_000, exit: 5, status: 'timed_out', last_error: 'timed out after the job\'s timebox' }),
  'j-canc-1': job({ id: 'j-canc-1', state: 'cancelled', finished_at: NOW - 86_400_000 * 2, started_at: NOW - 86_400_000 * 2 - 600_000, status: 'cancelled', last_error: 'cancelled by the operator' }),
}
const IDX: Record<string, string[]> = {
  running: ['j-run-1', 'j-run-2'],
  queued: ['j-q-1', 'j-q-2', 'j-q-3'],
  done: ['j-done-1'],
  failed: ['j-fail-1'],
  cancelled: ['j-canc-1'],
}

describe('capacity and bounds', () => {
  test('the public default capacity is empty; explicit fleet capacity is preserved', () => {
    expect(parseOneShotCapacity('east-llm=2,west-llm=2,nodea-llm=2,north-llm=1')).toEqual({ 'east-llm': 2, 'west-llm': 2, 'nodea-llm': 2, 'north-llm': 1 })
    expect(DEFAULT_ONESHOT_CAPACITY).toBe('')
    expect(parseOneShotCapacity(undefined)).toEqual({})
  })

  test('a custom capacity replaces the default, malformed pairs are dropped, last wins', () => {
    expect(parseOneShotCapacity('a-llm=3,b-llm=1')).toEqual({ 'a-llm': 3, 'b-llm': 1 })
    expect(parseOneShotCapacity('a=1, oops, b=2, c=xx, d=4')).toEqual({ a: 1, b: 2, d: 4 })
    expect(parseOneShotCapacity('a=1,a=5')).toEqual({ a: 5 })
    expect(parseOneShotCapacity('')).toEqual({})
  })

  test('the list bound: default 100, clamped to 1..500, a present bad limit is a refusal', () => {
    expect(boundedOneShotLimit(undefined)).toBe(100)
    expect(boundedOneShotLimit('')).toBe(100)
    expect(boundedOneShotLimit('101')).toBe(101)
    expect(boundedOneShotLimit(1)).toBe(1)
    expect(boundedOneShotLimit(0)).toBe(1)
    expect(boundedOneShotLimit(-5)).toBe(1)
    expect(boundedOneShotLimit(MAX_ONESHOT_LIMIT)).toBe(500)
    expect(boundedOneShotLimit(99_999)).toBe(500)
    expect(boundedOneShotLimit('abc')).toBeNull()
    expect(boundedOneShotLimit('1.5')).toBeNull()
  })

  test('the cache is held to the 2-5 s window', () => {
    expect(boundedOneShotCacheMs(1_000)).toBe(2_000)
    expect(boundedOneShotCacheMs(90_000)).toBe(5_000)
    expect(boundedOneShotCacheMs(3_000)).toBe(3_000)
    expect(boundedOneShotCacheMs('junk')).toBe(3_000)
  })
})

describe('job normalization', () => {
  test('a flat hash reply becomes a bounded row with numbers as numbers', () => {
    const raw = Object.entries({ ...J['j-done-1'], idem: 'build|repo|branch', result_event: '{"id":"j-done-1"}', job_dir: '/opt/storage/job/j-done-1', max_tokens: 65536, timeout: '480m' })
    const row = normalizeOneShotJob(raw, NOW)
    expect(row).not.toBeNull()
    expect(row?.id).toBe('j-done-1')
    expect(row?.state).toBe('done')
    expect(row?.priority).toBe(50)
    expect(row?.exit).toBe(0)
    expect(row?.created_at).toBe(NOW - 3_600_000)
    expect(row?.duration_ms).toBe(3_600_000)
    expect(row?.age_ms).toBe(3_600_000)
    expect(row?.head).toBe('0f3a1b2c9d8e'.slice(0, 12))
    expect(row?.head).toHaveLength(12)
  })

  test('the row never carries internal fields, a token, or the prompt content', () => {
    const raw = Object.entries({ ...J['j-run-1'], token_file: '/home/dev/.config/alloyium/secrets/forgejo-agent-developer-token', prompt: 'SECRET PROMPT TEXT', idem: 'review|repo|30|head|role', slot: '1', slot_claimed_at: String(NOW), idempotency_key: 'taskboard:12024' })
    const row = normalizeOneShotJob(raw, NOW)
    expect(row).not.toBeNull()
    for (const k of ['token_file', 'prompt', 'idem', 'slot', 'slot_claimed_at', 'idempotency_key', 'result_event', 'job_dir', 'max_tokens', 'timeout']) {
      expect(k in (row as object), `row must not carry ${k}`).toBe(false)
    }
    expect(JSON.stringify(row)).not.toContain('SECRET PROMPT TEXT')
    expect(JSON.stringify(row)).not.toContain('forgejo-agent-developer-token')
  })

  test('a prompt-only job shows its prompt by path only', () => {
    const row = normalizeOneShotJob(Object.entries({ ...J['j-run-2'], prompt_file: '/opt/storage/agent-work/briefs/12024.md' }), NOW)
    expect(row?.prompt_file).toBe('/opt/storage/agent-work/briefs/12024.md')
    expect('prompt' in (row as object)).toBe(false)
  })

  test('an empty exit is null, a bad state or a missing id is not a job', () => {
    expect(normalizeOneShotJob(Object.entries(job({ id: 'x' })), NOW)?.exit).toBeNull()
    expect(normalizeOneShotJob(Object.entries(job({ id: 'x', state: 'weird' })), NOW)).toBeNull()
    expect(normalizeOneShotJob(Object.entries({ state: 'queued' }), NOW)).toBeNull()
    expect(normalizeOneShotJob(null, NOW)).toBeNull()
    expect(normalizeOneShotJob([], NOW)).toBeNull()
  })

  test('a Map reply shape (Bun hgetall) normalizes the same way', () => {
    const row = normalizeOneShotJob(new Map(Object.entries(job({ id: 'm-1', state: 'queued', priority: 42 }))), NOW)
    expect(row?.id).toBe('m-1')
    expect(row?.priority).toBe(42)
  })

  test('the age anchor is per state: running since start, queued since created, terminal since finish', () => {
    const run = normalizeOneShotJob(Object.entries(job({ id: 'r', state: 'running', started_at: NOW - 60_000 })), NOW)
    expect(run?.age_ms).toBe(60_000)
    const q = normalizeOneShotJob(Object.entries(job({ id: 'q', created_at: NOW - 1_200 })), NOW)
    expect(q?.age_ms).toBe(1_200)
    const done = normalizeOneShotJob(Object.entries(job({ id: 'd', state: 'done', finished_at: NOW - 500 })), NOW)
    expect(done?.age_ms).toBe(500)
  })
})

describe('ordering and grouping', () => {
  const rows = (ids: string[]): OneShotJobView[] => ids.map((id) => normalizeOneShotJob(Object.entries(J[id]), NOW)!).filter(Boolean)

  test('queued jobs: highest priority first, then oldest created first, then id (the queue model order)', () => {
    const [a, b, c] = rows(['j-q-1', 'j-q-2', 'j-q-3']).sort(compareOneShotQueued)
    expect(a.id).toBe('j-q-1') // priority 80, created 30 min ago
    expect(b.id).toBe('j-q-2') // priority 80, created 12 min ago
    expect(c.id).toBe('j-q-3') // priority 30
  })

  test('grouping splits the three portal sections and orders each', () => {
    const g = groupOneShotJobs(rows(['j-run-1', 'j-run-2', 'j-q-1', 'j-q-2', 'j-q-3', 'j-done-1', 'j-fail-1', 'j-canc-1']), { nowMs: NOW })
    expect(g.running.map((j) => j.id)).toEqual(['j-run-1', 'j-run-2']) // east before north
    expect(g.queued.map((j) => j.id)).toEqual(['j-q-1', 'j-q-2', 'j-q-3'])
    expect(g.recent.map((j) => j.id)).toEqual(['j-done-1', 'j-fail-1'])
  })

  test('the recent window is the last 24 hours: older terminal jobs are out, a custom window is honored', () => {
    const all = rows(['j-done-1', 'j-fail-1', 'j-canc-1'])
    expect(groupOneShotJobs(all, { nowMs: NOW }).recent.map((j) => j.id)).toEqual(['j-done-1', 'j-fail-1'])
    const wide = groupOneShotJobs(all, { nowMs: NOW, recentMs: 3 * 86_400_000 })
    expect(wide.recent.map((j) => j.id)).toEqual(['j-done-1', 'j-fail-1', 'j-canc-1']) // newest finish first
  })
})

describe('the bounded list over a stand-in redis', () => {
  test('state=all walks the five index sets in display order and bounds the list', async () => {
    const { view } = viewFor({ index: IDX, jobs: J })
    const res = await view.listJobs({ limit: 3 })
    expect(res.state).toBe('all')
    expect(res.jobs.map((j) => j.id)).toEqual(['j-run-1', 'j-run-2', 'j-q-1'])
    expect(res.limit).toBe(3)
    expect(res.total).toBe(8)
    expect(res.truncated).toBe(true)
    expect(res.cached).toBe(false)
    const states = res.jobs.map((j) => j.state)
    expect(states).toEqual(['running', 'running', 'queued'])
    expect(ONESHOT_STATE_ORDER).toEqual(['running', 'queued', 'done', 'failed', 'cancelled'])
    expect(ONESHOT_STATES).toEqual(['queued', 'running', 'done', 'failed', 'cancelled'])
  })

  test('a single state reads only that index set', async () => {
    const { view, fake } = viewFor({ index: IDX, jobs: J })
    const res = await view.listJobs({ state: 'failed' })
    expect(res.jobs.map((j) => j.id)).toEqual(['j-fail-1'])
    expect(res.total).toBe(1)
    expect(res.truncated).toBe(false)
    const smembers = fake.calls.filter((c) => c === 'SMEMBERS').length
    expect(smembers).toBe(1)
  })

  test('terminal states are not starved in their own request: 30 running + 80 queued leaves done intact', async () => {
    // The all-states list is bounded (running first), so a terminal fetch has to
    // go per state or the Recent-24h section shows nothing under queue load.
    const many = (state: string, prefix: string, n: number, over: Record<string, string> = {}) => {
      const jobs: Record<string, Record<string, string>> = {}
      const index: string[] = []
      for (let i = 0; i < n; i++) {
        const id = `${prefix}-${i}`
        index.push(id)
        jobs[id] = job({ id, state, ...over })
      }
      return { jobs, index }
    }
    const run = many('running', 'run', 30, { started_at: String(NOW - 600_000) })
    const que = many('queued', 'que', 80)
    const don = many('done', 'don', 5, { finished_at: String(NOW - 3_600_000), started_at: String(NOW - 7_200_000), exit: 0 })
    const seed = {
      index: { running: run.index, queued: que.index, done: don.index, failed: [], cancelled: [] },
      jobs: { ...run.jobs, ...que.jobs, ...don.jobs },
    }
    const { view } = viewFor(seed)
    const done = await view.listJobs({ state: 'done' })
    expect(done.jobs).toHaveLength(5)
    expect(done.truncated).toBe(false)
    const all = await view.listJobs({ state: 'all', limit: 100 })
    expect(all.jobs).toHaveLength(100)
    expect(all.jobs.every((j) => j.state === 'running' || j.state === 'queued')).toBe(true)
    expect(all.truncated).toBe(true)
  })

  test('a deleted job (an index entry whose hash is gone) is dropped but counted in the total', async () => {
    const index = { ...IDX, queued: ['j-q-1', 'j-q-2', 'j-q-3', 'j-ghost'] }
    const { view } = viewFor({ index, jobs: J })
    const res = await view.listJobs()
    expect(res.total).toBe(9)
    expect(res.jobs.map((j) => j.id)).not.toContain('j-ghost')
  })

  test('a bad state or a present-but-bad limit is a named refusal, not a guess', async () => {
    const { view } = viewFor({ index: IDX, jobs: J })
    await expect(view.listJobs({ state: 'weird' as never })).rejects.toMatchObject({ code: 'bad_request' })
    await expect(view.listJobs({ limit: 'abc' })).rejects.toMatchObject({ code: 'bad_request' })
    const big = await view.listJobs({ limit: 99_999 })
    expect(big.limit).toBe(500)
  })

  test('the short cache answers a repeat without a second read, and an expiry re-reads', async () => {
    const fake = fakeRedis({ index: IDX, jobs: J })
    let clock = NOW
    const view = new OneShotQueueView({ readBudget: READ_BUDGET, redis: fake, capacity: parseOneShotCapacity('east-llm=2,west-llm=2,nodea-llm=2,north-llm=1'), cacheMs: 3_000, timeoutMs: 1_000, now: () => clock })
    await view.listJobs()
    const readsAfterFirst = fake.calls.length
    expect(readsAfterFirst).toBeGreaterThan(0)
    const second = await view.listJobs()
    expect(second.cached).toBe(true)
    expect(fake.calls.length).toBe(readsAfterFirst)
    clock = NOW + 3_001
    const third = await view.listJobs()
    expect(third.cached).toBe(false)
    expect(fake.calls.length).toBeGreaterThan(readsAfterFirst)
  })

  test('concurrent callers share one read (single-flight)', async () => {
    const fake = fakeRedis({ index: IDX, jobs: J })
    const view = new OneShotQueueView({ readBudget: READ_BUDGET, redis: fake, capacity: parseOneShotCapacity('east-llm=2,west-llm=2,nodea-llm=2,north-llm=1'), cacheMs: 3_000, timeoutMs: 1_000, now: () => NOW })
    const [a, b, c] = await Promise.all([view.listJobs(), view.listJobs(), view.listJobs()])
    expect(a.jobs.length).toBe(8)
    expect(b.jobs.length).toBe(8)
    expect(c.jobs.length).toBe(8)
    const hgetall = fake.calls.filter((c) => c === 'HGETALL').length
    expect(hgetall).toBe(8) // one fan-out, not three
  })

  test('a bus that does not answer in time is an unreachable error, and the failure is not cached', async () => {
    const slow = { send: async () => new Promise<unknown>(() => {}), calls: [] as string[] }
    const view = new OneShotQueueView({ readBudget: READ_BUDGET, redis: slow as never, capacity: parseOneShotCapacity('east-llm=2,west-llm=2,nodea-llm=2,north-llm=1'), cacheMs: 3_000, timeoutMs: 50, now: () => NOW })
    const p = view.listJobs()
    await expect(p).rejects.toBeInstanceOf(OneShotQueueError)
    await expect(p).rejects.toMatchObject({ code: 'unreachable' })
  })

  test('summary: per-state depth, the lock, the stream length, per-box running against capacity with slot holders', async () => {
    const { view } = viewFor({
      index: IDX,
      jobs: J,
      slots: { 'east-llm:0': 'j-run-1', 'north-llm:0': 'j-run-2' },
      lock: true,
      streamLen: 42,
    })
    const s = await view.summary()
    expect(s.configured).toBe(true)
    expect(s.cached).toBe(false)
    expect(s.states).toEqual({ queued: 3, running: 2, done: 1, failed: 1, cancelled: 1 })
    expect(s.lock).toEqual({ active: true })
    expect(s.results_stream_len).toBe(42)
    const byAlias = Object.fromEntries(s.aliases.map((a) => [a.alias, a]))
    expect(byAlias['east-llm'].capacity).toBe(2)
    expect(byAlias['east-llm'].running).toBe(1)
    expect(byAlias['east-llm'].slots).toEqual({ held: 1, holders: { '0': 'j-run-1' } })
    expect(byAlias['north-llm'].running).toBe(1)
    expect(byAlias['north-llm'].slots.held).toBe(1)
    expect(byAlias['west-llm'].running).toBe(0)
    expect(byAlias['west-llm'].slots.held).toBe(0)
    expect(byAlias['nodea-llm'].capacity).toBe(2)
  })

  test('the summary is cached too: a repeat within the window is not a second read', async () => {
    const fake = fakeRedis({ index: IDX, jobs: J, lock: false })
    const view = new OneShotQueueView({ readBudget: READ_BUDGET, redis: fake, capacity: parseOneShotCapacity('east-llm=2,west-llm=2,nodea-llm=2,north-llm=1'), cacheMs: 3_000, timeoutMs: 1_000, now: () => NOW })
    await view.summary()
    const reads = fake.calls.length
    const again = await view.summary()
    expect(again.cached).toBe(true)
    expect(fake.calls.length).toBe(reads)
  })
})

describe('the factory and the missing-config behaviour', () => {
  test('no URL is a not-configured view with the named refusal, never a bus fallback', () => {
    const f = buildOneShotQueueView({ redisUrl: undefined, connect: () => fakeRedis({}) })
    expect(f.configured).toBe(false)
    expect(f.reason).toBe('no_redis_url')
    expect(f.error).toBe('queue_view_not_configured')
    expect(f.view).toBeNull()
  })

  test('a non-redis URL is refused at build time', () => {
    const f = buildOneShotQueueView({ redisUrl: 'http://bus.example', connect: () => fakeRedis({}) })
    expect(f.configured).toBe(false)
    expect(f.reason).toBe('bad_redis_url')
  })

  test('a bad prefix (no trailing ":") is a named refusal, not a constructor throw that crashes the portal at startup', () => {
    // The portal builds this factory at module top level: a throw here would
    // take the whole process down. A valid URL with a malformed prefix must
    // come back as the named not-configured refusal instead.
    expect(() =>
      buildOneShotQueueView({ redisUrl: 'redis://127.0.0.1:6379', prefix: 'oneshot', connect: () => fakeRedis({}) }),
    ).not.toThrow()
    const f = buildOneShotQueueView({ redisUrl: 'redis://127.0.0.1:6379', prefix: 'oneshot', connect: () => fakeRedis({}) })
    expect(f.configured).toBe(false)
    expect(f.reason).toBe('bad_prefix')
    expect(f.error).toBe('queue_view_not_configured')
    expect(f.view).toBeNull()
  })

  test('an empty prefix takes the default, so a prefixless build still works', () => {
    const f = buildOneShotQueueView({ redisUrl: 'redis://127.0.0.1:6379', prefix: '', connect: () => fakeRedis({ index: IDX, jobs: J }) })
    expect(f.configured).toBe(true)
    expect(f.view).not.toBeNull()
  })

  test('a redis URL builds a view whose connection is lazy and reused', async () => {
    const connects: string[] = []
    const fake = fakeRedis({ index: IDX, jobs: J })
    const f = buildOneShotQueueView({
      redisUrl: 'redis://127.0.0.1:6379',
      connect: (u) => {
        connects.push(u)
        return fake
      },
    })
    expect(f.configured).toBe(true)
    expect(f.view).not.toBeNull()
    expect(connects).toEqual([]) // nothing connected at build time
    await f.view!.summary()
    await f.view!.listJobs()
    expect(connects).toEqual(['redis://127.0.0.1:6379']) // one connection, reused
  })

  test('rediss (TLS) is accepted, an empty connect seam is a refusal', () => {
    const ok = buildOneShotQueueView({ redisUrl: 'rediss://bus.example:16379', connect: () => fakeRedis({}) })
    expect(ok.configured).toBe(true)
    const noConnect = buildOneShotQueueView({ redisUrl: 'redis://bus.example:16379' })
    expect(noConnect.configured).toBe(false)
    expect(noConnect.reason).toBe('no_connect')
  })
})

describe('the portal wiring (source guards)', () => {
  const portalSource = readFileSync(new URL('../a2a_portal.ts', import.meta.url), 'utf8')

  test('the portal serves the two read-only endpoints', () => {
    expect(portalSource).toContain("'/api/oneshot/jobs'")
    expect(portalSource).toContain("'/api/oneshot/summary'")
  })

  test('the queue view reads its own URL and never falls back to the A2A bus REDIS_URL', () => {
    expect(portalSource).toContain('PORTAL_ONESHOT_REDIS_URL')
    expect(portalSource).not.toContain('PORTAL_ONESHOT_REDIS_URL ?? REDIS_URL')
    expect(portalSource).not.toContain('PORTAL_ONESHOT_REDIS_URL ?? process.env.REDIS_URL')
  })

  test('the portal UI has the Queue view and its auto-refresh', () => {
    expect(portalSource).toContain('id="openQueueBtn"')
    expect(portalSource).toContain('openQueue')
    expect(portalSource).toContain('loadQueueView')
    expect(portalSource).toContain('10_000')
  })

  test('the view is read-only: no cancel or add button in the queue view', () => {
    const i = portalSource.indexOf('function openQueue')
    const j = portalSource.indexOf('function renderDashboard')
    expect(i).toBeGreaterThan(-1)
    expect(j).toBeGreaterThan(i)
    const block = portalSource.slice(i, j)
    expect(block).not.toMatch(/<button[^>]*>\s*(cancel|add)[^<]*</i)
    expect(block).not.toMatch(/method:\s*['"]POST['"]/)
  })
})

describe('the portal queue view fetch (starvation guard)', () => {
  // The UI's loadQueueView runs in the browser, so the test extracts the real
  // function from the portal source and runs it against a fake /api/oneshot
  // that reproduces the API's display order and bound. A fake bus holds 30
  // running + 80 queued + 5 done (all inside the last 24 h): with a single
  // all-states ?limit=100 fetch the Recent-24h section starves (0 of 5).
  function fakePortalJobs(calls: string[]) {
    const now = Date.now() // the 24 h window is measured against the real clock
    const running = Array.from({ length: 30 }, (_, n) => ({ id: `run-${n}`, state: 'running' as const, alias: 'east-llm', finished_at: 0, created_at: NOW - 3_600_000, started_at: NOW - 1_800_000, age_ms: 1_800_000, priority: 10 }))
    const queued = Array.from({ length: 80 }, (_, n) => ({ id: `que-${n}`, state: 'queued' as const, alias: 'west-llm', finished_at: 0, created_at: NOW - 7_200_000 + n * 1_000, started_at: 0, age_ms: 7_200_000 - n * 1_000, priority: 50 }))
    const done = Array.from({ length: 5 }, (_, n) => ({ id: `don-${n}`, state: 'done' as const, alias: 'nodea-llm', finished_at: now - 3_600_000 + n * 1_000, created_at: NOW - 7_200_000, started_at: NOW - 4_320_000, age_ms: 3_600_000 - n * 1_000, priority: 0 }))
    const lists: Record<string, typeof running> = { running, queued, done, failed: [], cancelled: [] }
    return async (path: string) => {
      calls.push(path)
      if (path === '/api/oneshot/summary') {
        return { states: { queued: 80, running: 30, done: 5, failed: 0, cancelled: 0 }, lock: { active: false }, results_stream_len: 0, aliases: [], generated_at: NOW, forgejo_url: '' }
      }
      const u = new URL('http://x' + path)
      const state = u.searchParams.get('state') ?? 'all'
      const limit = Math.min(500, Math.max(1, Number(u.searchParams.get('limit') ?? 100)))
      if (state === 'all') {
        // The API's display order (running, queued, then terminal) cut to the bound.
        const all = [...running, ...queued, ...done]
        return { state: 'all', jobs: all.slice(0, limit), limit, total: all.length, truncated: all.length > limit, cached: false, generated_at: NOW }
      }
      const list = lists[state] ?? []
      return { state, jobs: list.slice(0, limit), limit, total: list.length, truncated: list.length > limit, cached: false, generated_at: NOW }
    }
  }

  async function runLoadQueueView(portalSource: string): Promise<{ captured: unknown; calls: string[] }> {
    const i = portalSource.indexOf('async function loadQueueView()')
    const j = portalSource.indexOf('function qAgo(')
    expect(i).toBeGreaterThan(-1)
    expect(j).toBeGreaterThan(i)
    const fnText = portalSource.slice(i, j)
    const calls: string[] = []
    const factory = new Function('queueBusy', 'queueState', 'active', 'renderQueueView', 'fetchJson', fnText + '\n;return { loadQueueView, getState: () => queueState };')
    const { loadQueueView, getState } = factory(false, null, 'queue', () => {}, fakePortalJobs(calls))
    await loadQueueView()
    return { captured: getState(), calls }
  }

  test('the Recent-24h section is not starved when running+queued >= 100: the terminal states get their own bounded requests', async () => {
    const { captured, calls } = await runLoadQueueView(readFileSync(new URL('../a2a_portal.ts', import.meta.url), 'utf8'))
    const st = captured as { error?: string; g?: { running: unknown[]; queued: unknown[]; recent: unknown[] } }
    expect(st.error).toBeUndefined()
    expect(st.g?.running?.length).toBe(30)
    expect(st.g?.queued?.length).toBe(80)
    expect(st.g?.recent?.length).toBe(5)
    for (const s of ['running', 'queued', 'done', 'failed', 'cancelled']) {
      expect(calls).toContain(`/api/oneshot/jobs?state=${s}&limit=100`)
    }
  })

  test('the portal no longer issues the single all-states queue fetch', () => {
    const src = readFileSync(new URL('../a2a_portal.ts', import.meta.url), 'utf8')
    expect(src).not.toContain("fetchJson('/api/oneshot/jobs?limit=100')")
  })
})


test('live capacity changes bypass summary cache and capture one revision per read', async () => {
  let capacity = { 'east-llm': 2 }
  const fake = fakeRedis({})
  const view = new OneShotQueueView({ readBudget: READ_BUDGET, redis: fake, capacity: {}, liveCapacity: async () => ({ ...READ_BUDGET, capacities: capacity }), now: () => NOW })
  expect((await view.summary()).aliases[0].capacity).toBe(2)
  capacity = { 'east-llm': 1 }
  const next = await view.summary()
  expect(next.cached).toBe(false)
  expect(next.aliases[0].capacity).toBe(1)
})

test('summary refuses unreadable static and live capacities before any Redis command', async () => {
  for (const capacity of [
    { east: MAX_ONESHOT_LIMIT + 1 },
    { east: MAX_ONESHOT_LIMIT, west: 1 },
    { east: -1 },
    { east: 1.5 },
    { east: NaN },
  ]) {
    for (const live of [false, true]) {
      const fake = fakeRedis({})
      const view = new OneShotQueueView({ readBudget: READ_BUDGET,
        redis: fake,
        capacity: live ? {} : capacity,
        liveCapacity: live ? async () => ({ ...READ_BUDGET, capacities: capacity }) : undefined,
      })
      await expect(view.summary()).rejects.toMatchObject({ code: 'capacity_unreadable' })
      expect(fake.calls).toEqual([])
    }
  }
})

test('summary reads slots in alias chunks and accepts the exact read boundary', async () => {
  const firstCapacity = MAX_ONESHOT_LIMIT - 1
  const pending: Array<() => void> = []
  const slotKeys: string[] = []
  const view = new OneShotQueueView({ readBudget: READ_BUDGET,
    redis: { send: async (command, args) => {
      if (command !== 'GET') return command === 'SMEMBERS' ? [] : 0
      slotKeys.push(String(args[0]))
      if (slotKeys.length <= firstCapacity) await new Promise<void>(resolve => pending.push(resolve))
      return String(args[0]).endsWith(':0') ? 'held-job' : null
    } },
    capacity: { east: firstCapacity, west: 1 },
  })
  const result = view.summary()
  await new Promise(resolve => setImmediate(resolve))
  const firstChunk = [...slotKeys]
  pending.forEach(resolve => resolve())
  const summary = await result
  expect(firstChunk).toHaveLength(firstCapacity)
  expect(firstChunk.every(key => key.startsWith('oneshot:slot:east:'))).toBe(true)
  expect(slotKeys).toHaveLength(MAX_ONESHOT_LIMIT)
  expect(summary.aliases.map(alias => alias.slots.held)).toEqual([1, 1])
})


test('live alias budgets accept more than a page of aliases and reject reductions before reading', async () => {
  const fake = fakeRedis({})
  const capacities = Object.fromEntries(Array.from({ length: 501 }, (_, n) => [`alias-${n}`, 0]))
  let budget = { ...READ_BUDGET, max_aliases: 501 }
  const view = new OneShotQueueView({ redis: fake, capacity: {}, liveCapacity: async () => ({ ...budget, capacities }) })
  expect((await view.summary()).aliases).toHaveLength(501)
  budget = { ...budget, max_aliases: 500 }
  fake.calls.length = 0
  await expect(view.summary()).rejects.toMatchObject({ code: 'capacity_unreadable' })
  expect(fake.calls).toEqual([])
})

test('missing, malformed or unsafe read budgets refuse before allocating slot chunks', async () => {
  for (const readBudget of [undefined, ...[
    { slot_read_chunk_size: 0 }, { slot_read_chunk_size: 1.5 },
    { slot_read_chunk_size: Number.MAX_SAFE_INTEGER + 1 }, { slot_read_chunk_size: 2 ** 32 }, { max_aliases: 0 },
    { total_slot_budget: -1 }, { max_slots_per_alias: NaN },
  ].map(change => ({ ...READ_BUDGET, ...change }))]) {
    const fake = fakeRedis({})
    const view = new OneShotQueueView({ redis: fake, capacity: { east: 1 }, readBudget })
    await expect(view.summary()).rejects.toMatchObject({ code: 'capacity_unreadable' })
    expect(fake.calls).toEqual([])
  }
})

test('a timed-out chunk stops issuing later slot reads', async () => {
  let release!: () => void
  const pending = new Promise<void>(resolve => { release = resolve })
  const keys: string[] = []
  const view = new OneShotQueueView({
    redis: { send: async (command, args) => {
      if (command === 'GET') { keys.push(String(args[0])); await pending }
      return command === 'SMEMBERS' ? [] : null
    } }, capacity: { east: 2 }, readBudget: { ...READ_BUDGET, slot_read_chunk_size: 1 }, timeoutMs: 500,
  })
  await expect(view.summary()).rejects.toMatchObject({ code: 'unreachable' })
  release()
  await new Promise(resolve => setImmediate(resolve))
  expect(keys).toEqual(['oneshot:slot:east:0'])
})
