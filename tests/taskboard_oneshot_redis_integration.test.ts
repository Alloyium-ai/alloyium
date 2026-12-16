import { afterAll, beforeAll, describe, expect, test } from 'bun:test'
import { RedisClient } from 'bun'
import { VerdictBindings, bindingKey, ownerClaimKey } from '../src/forgejo/forgejo_verdict_delivery.ts'
import { randomUUID } from 'node:crypto'
import { mkdtempSync, rmSync } from 'node:fs'
import { createServer } from 'node:net'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { RedisOneshotIntakeLedger } from '../src/taskboard/taskboard_oneshot_receipts.ts'
import { ONESHOT_ENDPOINTS, OneshotIntakeClient, OneshotResultsConsumer, buildOneshotIntakeSpec, oneshotIdempotencyKey,
  type OneshotRedis } from '../src/taskboard/taskboard_oneshot_queue.ts'
import type { OneshotExecutionSelection } from '../src/taskboard/taskboard_oneshot_routing.ts'

// A private redis-server on a free loopback port. CI installs redis-server; without it the suite
// skips. No Redis URL comes from the ambient environment.
const redisBinary = Bun.which('redis-server')
// Explicit fixture retention for event receipts; the dispatcher passes its configured window.
const RECEIPT_TTL_SEC = 3600
let endpoint = ''
let server: ReturnType<typeof Bun.spawn> | undefined
let dataDir = ''

async function freePort(): Promise<number> {
  const probe = createServer()
  await new Promise<void>(resolve => probe.listen(0, '127.0.0.1', resolve))
  const port = (probe.address() as { port: number }).port
  await new Promise<void>(resolve => probe.close(() => resolve()))
  return port
}

beforeAll(async () => {
  if (!redisBinary) return
  dataDir = mkdtempSync(join(tmpdir(), 'oneshot-redis-'))
  const port = await freePort()
  server = Bun.spawn([redisBinary, '--bind', '127.0.0.1', '--port', String(port), '--save', '',
    '--appendonly', 'no', '--dir', dataDir], { stdout: 'ignore', stderr: 'pipe' })
  endpoint = `redis://127.0.0.1:${port}`
  const probe = new RedisClient(endpoint)
  try {
    let ready = false
    for (let attempt = 0; attempt < 200 && !ready; attempt++) {
      try { ready = await probe.send('PING', []) === 'PONG' } catch { await Bun.sleep(10) }
    }
    if (!ready) throw new Error('private redis-server did not answer PING')
  } finally { probe.close() }
})

afterAll(async () => {
  server?.kill()
  await server?.exited
  if (dataDir) rmSync(dataDir, { recursive: true, force: true })
})

describe.skipIf(!redisBinary)('real Redis/Bun result recovery', () => {
  test('atomic intake receipts survive restart, preserve history and reject stale release', async () => {
    const redis = new RedisClient(endpoint, {autoReconnect:false,maxRetries:0})
    const prefix = `repair-receipts:${randomUUID()}:`, stream=prefix+'stream', key='taskboard:10481'
    const spec=buildOneshotIntakeSpec({taskId:10481,repo:'sample-owner/alloyium',base:'release-01.09.30a',branch:'feat/10481-smoke',prompt:'Proof',endpoint:'east',priority:50})
    const first=new RedisOneshotIntakeLedger(redis,RECEIPT_TTL_SEC,prefix)
    try {
      const a=await first.submitAtomic(key,'event-A',stream,spec)
      const restarted=new RedisOneshotIntakeLedger(redis,RECEIPT_TTL_SEC,prefix)
      const duplicate=await restarted.submitAtomic(key,'event-A',stream,spec)
      expect(duplicate.id).toBe(a.id); expect(duplicate.duplicate).toBe(true)
      expect(await redis.send('XLEN',[stream])).toBe(1)
      // 13453: the owner refuses an unknown field, so the stream entry has no pr_base; the receipt keeps it.
      const [[, fields]] = await redis.send('XRANGE',[stream,'-','+']) as [string, string[]][]
      expect(JSON.parse(fields[fields.indexOf('spec')+1]!)).not.toHaveProperty('pr_base')
      expect(spec.pr_base).toBe('release-01.09.30a')
      expect(await restarted.clear(key,a.id)).toBe(true)
      // The released generation stays readable by id (13330); 12749 stores its prompt cut evidence.
      expect(await restarted.readRetained(key,a.id)).toEqual({id:a.id,spec,prompt:{truncated:false,note:''}})
      expect(await restarted.readRetained(key,'999-0')).toBeNull()
      const b=await restarted.submitAtomic(key,'event-B',stream,spec)
      expect(b.id).not.toBe(a.id)
      expect(await first.clear(key,a.id)).toBe(false)
      expect(await restarted.get(key)).toBe(b.id)
      // A redelivery after terminal release still names A, while B stays live.
      expect((await first.submitAtomic(key,'event-A',stream,spec)).id).toBe(a.id)
      expect(await redis.send('XLEN',[stream])).toBe(2)
    } finally {
      const keys=await redis.send('KEYS',[prefix+'*']) as string[]
      if(keys.length)await redis.send('DEL',keys)
      redis.close()
    }
  })

  test('managed owned results without intake identity keep their pending debt', async () => {
    const redis = new RedisClient(endpoint, {autoReconnect:false,maxRetries:0})
    const stream=`repair-owned:${randomUUID()}`,group='owned-'+randomUUID()
    let comments=0,settles=0,clears=0
    try {
      await redis.send('XGROUP',['CREATE',stream,group,'0','MKSTREAM'])
      const id=await redis.send('XADD',[stream,'*','id','owned','status','done','requester','taskboard-dispatcher','idempotency_key','taskboard:10481'])
      await redis.send('XREADGROUP',['GROUP',group,'consumer','STREAMS',stream,'>'])
      const consumer=new OneshotResultsConsumer({redis,stream,group,requireIntakeIdentity:true,postComment:async()=>{comments++},settleRun:async()=>{settles++},clearAwait:async()=>{clears++}})
      expect((await consumer.handle({entryId:String(id),id:'owned',status:'done',requester:'taskboard-dispatcher',idempotency_key:'taskboard:10481'})).action).toBe('failed')
      expect((await redis.send('XPENDING',[stream,group]) as any[])[0]).toBe(1)
      expect([comments,settles,clears]).toEqual([0,0,0])
    } finally {await redis.send('DEL',[stream]);redis.close()}
  })

  test('continuous foreign traffic prunes receipt age and audits repeated expired entries', async () => {
    const redis = new RedisClient(endpoint, { autoReconnect: false, maxRetries: 0 })
    const group = 'retention-' + randomUUID(), key = `oneshot:results:ignored:v1:${group}`
    let now = 100_000
    const consumer = new OneshotResultsConsumer({ redis, group, now: () => now, commentedTtlSec: 2,
      postComment: async () => { throw Error('foreign result must not comment') } })
    const foreign = (entryId: string) => ({entryId, id: 'foreign', status: 'done'})
    try {
      expect((await consumer.handle(foreign('1-0'))).action).toBe('ignored')
      now += 1000; await consumer.handle(foreign('2-0'))
      now += 1500; await consumer.handle(foreign('3-0'))
      expect(await redis.send('ZCARD', [key])).toBe(2)
      now += 1000; await consumer.handle(foreign('1-0'))
      const receipts = await redis.send('ZRANGE', [key, '0', '-1']) as string[]
      expect(receipts.some(value => JSON.parse(value).entry_id === '1-0')).toBe(true)
      expect(receipts.some(value => JSON.parse(value).entry_id === '2-0')).toBe(false)
    } finally { await redis.send('DEL', [key]); redis.close() }
  })
  test('RESP3 recovery audits sixteen foreign entries, acknowledges them, and keeps history', async () => {
    const redis = new RedisClient(endpoint, { autoReconnect: false, maxRetries: 0 })
    const stream = `repair-fixture:${randomUUID()}`
    const group = 'fixture-' + randomUUID()
    const log: string[] = []
    let claims = 0
    const bus = { send: (command: string, args: unknown[]) => {
      if (command === 'XAUTOCLAIM') claims++
      return redis.send(command, args as string[])
    } }
    try {
      await redis.send('XGROUP', ['CREATE', stream, group, '0', 'MKSTREAM'])
      for (let n = 0; n < 16; n++) await redis.send('XADD', [stream, '*', 'id', `old-review-${n}`,
        'status', n < 13 ? 'done' : 'failed', 'exit', n < 13 ? '0' : '1'])
      await redis.send('XREADGROUP', ['GROUP', group, 'old-consumer', 'COUNT', '16', 'STREAMS', stream, '>'])
      expect((await redis.send('XPENDING', [stream, group]) as any[])[0]).toBe(16)
      const consumer = new OneshotResultsConsumer({ redis: bus, stream, group, consumer: 'old-consumer',
        log: x => log.push(x), postComment: async () => { throw Error('must not comment a foreign result') } })
      expect(await consumer.recoverPending()).toHaveLength(16)
      expect((await redis.send('XPENDING', [stream, group]) as any[])[0]).toBe(0)
      expect(await redis.send('XLEN', [stream])).toBe(16)
      expect(await redis.send('ZCARD', [`oneshot:results:ignored:v1:${group}`])).toBe(16)
      await consumer.reclaimStale(0)
      expect(claims).toBe(1)
      expect(log.includes('oneshot_results_reclaim_cursor_unresolved')).toBe(false)
      expect(consumer.progress().acknowledged).toBe(16)
    } finally {
      await redis.send('DEL', [stream, `oneshot:results:ignored:v1:${group}`])
      redis.close()
    }
  }, 10000)
})

// Receipt rules (ticket 12749, security review 6597). (a) Every event that reaches intake gets its
// own receipt before any duplicate answer. (b) An accepted receipt is read before any mutable
// preflight; a new event still passes the full validation.
const TASK_ID = 12749
const TICKET = oneshotIdempotencyKey(TASK_ID)
const BACKENDS = ['codex', 'pi'] as const
type Backend = typeof BACKENDS[number]

function selection(backend: Backend): OneshotExecutionSelection {
  return { backend, model: backend === 'codex' ? 'fixture-model' : '', effort: backend === 'codex' ? 'high' : '',
    endpoint: backend === 'codex' ? 'codex' : ONESHOT_ENDPOINTS.join(','), routing_revision: 1,
    routing_sha256: 'a'.repeat(64), routing_source: '{"backend":"fleet"}' }
}

type Lane = { redis: RedisClient; ledger: RedisOneshotIntakeLedger; stream: string; prefix: string }

function lane(ttlSec = RECEIPT_TTL_SEC): Lane {
  const redis = new RedisClient(endpoint, { autoReconnect: false, maxRetries: 0 })
  const prefix = `receipt-rules:${randomUUID()}:`
  return { redis, prefix, stream: `${prefix}stream`, ledger: new RedisOneshotIntakeLedger(redis as unknown as OneshotRedis, ttlSec, prefix) }
}

/** The full intake path on the real ledger. `failing` makes the signed execution projection throw. */
function intake(l: Lane, backend: Backend, failing = false,
  readOriginAgent?: (taskId: number) => Promise<string | null>): OneshotIntakeClient {
  return new OneshotIntakeClient({ redis: l.redis as unknown as OneshotRedis, ledger: l.ledger, stream: l.stream, readOriginAgent,
    env: { TASKBOARD_URL: 'http://taskboard.local' }, commitVerifier: null,
    branchLister: async () => ({ ok: true, branches: ['main', 'release-01.10.06a'] }),
    repoResolver: async () => ({ ok: true, project_id: 13, source: 'project-git-url',
      launch_worktree: 'http://forgejo.local/sample-owner/alloyium.git@main',
      project: { id: 13, name: 'alloyium', git_url: 'http://forgejo.local/sample-owner/alloyium.git' } }),
    executionResolver: async () => { if (failing) throw Error('signed projection unavailable'); return selection(backend) } })
}

const submitEvent = (client: OneshotIntakeClient, eventId: string) => client.submit({ taskId: TASK_ID, projectId: 13,
  eventId, title: 'Receipt rules', description: 'Fixture.', taskboardUrl: 'http://taskboard.local', task: {} })

async function accepted(client: OneshotIntakeClient, eventId: string): Promise<string> {
  const result = await submitEvent(client, eventId)
  if (!result.ok) throw Error(`fixture intake refused: ${result.error}`)
  return result.id
}

const streamLength = async (l: Lane) => Number(await l.redis.send('XLEN', [l.stream]))

async function closeLane(l: Lane): Promise<void> {
  const keys = await l.redis.send('KEYS', [`${l.prefix}*`]) as string[]
  if (keys.length) await l.redis.send('DEL', keys)
  l.redis.close()
}

describe.skipIf(!redisBinary)('origin attribution and verdict ownership', () => {
  test('optional lookup failure preserves intake without inventing an owner', async () => {
    const l = lane()
    try {
      const client = intake(l, 'codex', false, async () => { throw Error('taskboard unavailable') })
      const id = await accepted(client, 'no-lookup')
      const stored = await l.ledger.readActive(TICKET)
      expect(stored.id).toBe(id)
      expect(stored.spec).not.toHaveProperty('origin_agent_id')
      expect(await accepted(client, 'no-lookup')).toBe(id)
      expect(await streamLength(l)).toBe(1)
    } finally { await closeLane(l) }
  })

  test('a failed queue write still reports an intake failure', async () => {
    const l = lane()
    try {
      await l.redis.send('SET', [l.stream, 'wrong type'])
      const client = intake(l, 'pi', false, async () => 'fixture-owner')
      expect(await submitEvent(client, 'no-write')).toMatchObject({ok: false, error: 'oneshot_intake_push_failed'})
      expect(await l.ledger.readActive(TICKET)).toBeNull()
    } finally { await closeLane(l) }
  })

  test('receipts renew the owner claim and the binding for the same year', async () => {
    const redis = new RedisClient(endpoint, { autoReconnect: false, maxRetries: 0 })
    const bindings = new VerdictBindings({ call: (cmd, args) => redis.send(cmd, args) })
    const reg = { repo: 'sample-owner/alloyium', pr: 7, originAgentId: 'fixture-owner',
      ticket: '14643', source: 'manual' as const, actor: 'fixture-owner' }
    const receipt = { verdict: 'APPROVED' as const, reviewId: 9, head: 'a'.repeat(40),
      to: reg.originAgentId, messageId: 'fixture', deliveredAt: new Date().toISOString() }
    const key = bindingKey('dev', reg.repo, reg.pr)
    const owner = ownerClaimKey('dev', reg.repo, reg.pr)
    try {
      expect(await bindings.register('dev', reg)).toBe('registered')
      for (const k of [key, owner]) await redis.send('EXPIRE', [k, '30'])
      await bindings.recordReceipt('dev', reg.repo, reg.pr, receipt)
      for (const k of [key, owner]) {
        expect(Number(await redis.send('TTL', [k]))).toBeGreaterThan(31_500_000)
      }
      expect(await bindings.resolve('dev', reg.repo, reg.pr)).toMatchObject({
        kind: 'binding', record: { receipts: [receipt] },
      })
      expect(await bindings.register('dev', { ...reg, originAgentId: 'other-owner' })).toBe('conflict')
      // A mismatched claim must never be extended by a receipt.
      await redis.send('SET', [owner, 'other-owner', 'EX', '30'])
      await bindings.recordReceipt('dev', reg.repo, reg.pr, { ...receipt, messageId: 'ignored' })
      expect(Number(await redis.send('TTL', [owner]))).toBeLessThanOrEqual(30)
      expect(JSON.parse(String(await redis.send('GET', [key]))).receipts).toEqual([receipt])
    } finally { redis.close() }
  })
})

// Every receipt state that an event E can meet. `expect` names the intake E must get, or null for
// a new intake. Each setup uses the same backend as the event under test.
type Setup = (l: Lane, backend: Backend) => Promise<{ expect: string | null }>
const STATES: Array<{ name: string; ttlSec?: number; setup: Setup }> = [
  { name: 'no receipt and no active intake', setup: async () => ({ expect: null }) },
  { name: 'own receipt with its intake active', setup: async (l, b) => ({ expect: await accepted(intake(l, b), 'E') }) },
  { name: 'own receipt after its intake ended', setup: async (l, b) => {
    const id = await accepted(intake(l, b), 'E'); await l.ledger.clear(TICKET, id); return { expect: id } } },
  { name: 'own receipt while a newer intake is active', setup: async (l, b) => {
    const id = await accepted(intake(l, b), 'E'); await l.ledger.clear(TICKET, id)
    await accepted(intake(l, b), 'F'); return { expect: id } } },
  { name: 'another event intake active', setup: async (l, b) => ({ expect: await accepted(intake(l, b), 'F') }) },
  { name: 'another event receipt after its intake ended', setup: async (l, b) => {
    await l.ledger.clear(TICKET, await accepted(intake(l, b), 'F')); return { expect: null } } },
  { name: 'own receipt expired after its intake ended', ttlSec: 1, setup: async (l, b) => {
    await l.ledger.clear(TICKET, await accepted(intake(l, b), 'E')); await Bun.sleep(1_200); return { expect: null } } },
]

describe.skipIf(!redisBinary)('intake receipt rules on real Redis (12749)', () => {
  test('every receipt state and both backends: own receipt first, existing intake before preflight', async () => {
    for (const backend of BACKENDS) {
      for (const state of STATES) {
        const l = lane(state.ttlSec)
        const label = `${backend}: ${state.name}`
        try {
          const { expect: existing } = await state.setup(l, backend)
          const before = await streamLength(l)
          // Rule (b): a failing projection returns an existing intake and refuses only a new one.
          const outage = await submitEvent(intake(l, backend, true), 'E')
          if (existing) expect([label, outage]).toMatchObject([label, { ok: true, id: existing, duplicate: true }])
          else expect([label, outage]).toMatchObject([label, { ok: false, error: 'oneshot_intake_failed' }])
          expect([label, await streamLength(l)]).toEqual([label, before])
          // Rule (a): the event gets its own receipt, bound to the intake it was answered with.
          const result = await submitEvent(intake(l, backend), 'E')
          if (!result.ok) throw Error(`${label}: ${result.error}`)
          if (existing) expect([label, result.id, result.duplicate]).toEqual([label, existing, true])
          else expect([label, result.duplicate, result.spec?.backend]).toEqual([label, false, backend])
          expect([label, await streamLength(l)]).toEqual([label, before + (existing ? 0 : 1)])
          expect([label, (await l.ledger.claimExisting(TICKET, 'E'))?.id]).toEqual([label, result.id])
          // A replay after the active intake ends never creates another generation.
          const active = await l.ledger.get(TICKET)
          if (active) await l.ledger.clear(TICKET, active)
          const replay = await submitEvent(intake(l, backend, true), 'E')
          expect([label, replay]).toMatchObject([label, { ok: true, id: result.id, duplicate: true }])
          expect([label, await streamLength(l)]).toEqual([label, before + (existing ? 0 : 1)])
        } finally { await closeLane(l) }
      }
    }
  }, 30_000)

  test('missed value F1: two events against one active receipt, then a replay of B after A ends, make one intake', async () => {
    for (const backend of BACKENDS) {
      const l = lane()
      try {
        const a = await submitEvent(intake(l, backend), 'event-A')
        const b = await submitEvent(intake(l, backend), 'event-B')
        if (!a.ok || !b.ok) throw Error('fixture intake refused')
        expect([backend, a.duplicate, b.duplicate, b.id]).toEqual([backend, false, true, a.id])
        expect(await l.ledger.clear(TICKET, a.id)).toBe(true)
        const replay = await submitEvent(intake(l, backend), 'event-B')
        expect([backend, replay]).toMatchObject([backend, { ok: true, id: a.id, duplicate: true }])
        expect([backend, await streamLength(l)]).toEqual([backend, 1])
      } finally { await closeLane(l) }
    }
  })

  test('an event that races another acceptance gets its own receipt in the accept step', async () => {
    // Both events passed the pre-preflight claim before either accepted; the accept script binds the loser.
    for (const backend of BACKENDS) {
      const l = lane()
      try {
        const spec = { ...buildOneshotIntakeSpec({ taskId: TASK_ID, repo: 'sample-owner/alloyium', base: 'release-01.10.06a',
          branch: 'feat/12749-race', prompt: 'Race', endpoint: selection(backend).endpoint as never, priority: 50,
          execution: selection(backend), eventId: 'event-A' }) }
        const a = await l.ledger.submitAtomic(TICKET, 'event-A', l.stream, spec)
        const b = await l.ledger.submitAtomic(TICKET, 'event-B', l.stream, spec)
        expect([backend, a.duplicate, b.duplicate, b.id]).toEqual([backend, false, true, a.id])
        expect(await l.ledger.clear(TICKET, a.id)).toBe(true)
        expect([backend, (await l.ledger.claimExisting(TICKET, 'event-B'))?.id]).toEqual([backend, a.id])
        expect([backend, await streamLength(l)]).toEqual([backend, 1])
      } finally { await closeLane(l) }
    }
  })

  test('missed value F2: an active receipt and a failing resolver return the existing intake', async () => {
    for (const backend of BACKENDS) {
      const l = lane()
      try {
        const first = await submitEvent(intake(l, backend), 'event-A')
        if (!first.ok) throw Error('fixture intake refused')
        // A restarted dispatcher whose signed projection is unavailable redelivers the same event.
        const retry = await submitEvent(intake(l, backend, true), 'event-A')
        expect([backend, retry]).toMatchObject([backend, { ok: true, id: first.id, duplicate: true, spec: { backend } }])
        expect([backend, await streamLength(l)]).toEqual([backend, 1])
      } finally { await closeLane(l) }
    }
  })
})
