import { randomUUID, randomBytes, createHmac } from 'node:crypto'
import { readFileSync, writeFileSync, mkdirSync, mkdtempSync, rmSync } from 'node:fs'
import { connect } from 'nats'
import { generateEd25519Keypair } from '../onboard.ts'
import { Database } from 'bun:sqlite'
import assert from 'node:assert/strict'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { ledger } from '../portable/ledger.ts'
import { RedisClient } from 'bun'
if (
  process.env.ALLOYIUM_DISPOSABLE_BUS !== '1' ||
  !/^nats:\/\/127\.0\.0\.1:\d+$/.test(process.env.NATS_URL ?? '') ||
  !/^redis:\/\/127\.0\.0\.1:\d+$/.test(process.env.REDIS_URL ?? '')
)
  throw Error('Use fresh isolated test brokers')
const data = mkdtempSync(join(tmpdir(), 'review-fixture-'))
const redis = new RedisClient(process.env.REDIS_URL!)
const pub = (await generateEd25519Keypair()).pubB64
await redis.set('alloyium:a2a:pubkey:sample-owner', pub)
const ready = (u: string) => fetch(u + '/ready').then((r) => r.status)
let retarget = false,
  approved = false
const comments = new Map<number, any[]>()

const key = randomBytes(32).toString('hex')
for (const d of ['target', 'bridge', 'hook', 'spool', 'review'])
  mkdirSync(data + '/' + d, { recursive: true })
for (const [p, c] of Object.entries({
  'target/repo': '1',
  'hook/secret': key,
  'bridge/reader': 'test-only',
  'review/token': 'local-reviewer',
}))
  writeFileSync(data + '/' + p, c)
for (const who of ['review', 'bridge']) {
  const kp = await generateEd25519Keypair()
  writeFileSync(data + '/' + who + '/pub', kp.pubB64)
  writeFileSync(data + '/' + who + '/seed', kp.seedB64)
  if (who === 'bridge') writeFileSync(data + '/review/bridge.pub', kp.pubB64)
}
let failed = true,
  brainOK = true,
  badData = false
let second = '2'
let fifth = 'a',
  holdB = true
const fifthComments: { body: string; user: { login: string } }[] = []
const logs = { tries: 0, notes: [] as string[], comments: [] as number[] }
const repo = { id: 1, full_name: 'alloyium/hello-alloyium' }
const fixture = Bun.serve({
  hostname: '127.0.0.1',
  port: 0,
  async fetch(req) {
    const path = new URL(req.url).pathname
    const reply = (data: any, code = 200) =>
      Response.json(data, { status: code, headers: { 'X-Total-Count': '0' } })
    if (path === '/api/sources') return reply({ ok: true })
    if (path === '/api/pages') {
      if (!brainOK) return reply({}, 503)
      const value = (await req.json()) as any
      logs.notes.push(value.body)
      return reply({ page: value })
    }
    const m = path.match(/\/(pulls|issues)\/(\d+)(.*)$/)
    if (!m) return reply([], 200)
    const n = Number(m[2])
    if (m[3] === '/comments') {
      if (req.method === 'POST') {
        const { body } = (await req.json()) as any
        logs.comments.push(n)
        const saved = {
          body,
          user: { login: 'alloyium-review' },
          id: logs.comments.length,
        }
        if (n === 5) fifthComments.push(saved)
        comments.set(n, [...(comments.get(n) ?? []), saved])
        if (n === 6 && comments.get(n)?.length === 1) return reply({}, 503)
        return reply(saved, 201)
      }
      if (n === 5) return reply(fifthComments)
      if (n === 1 && failed) {
        logs.tries++
        return reply({ message: 'fixture-only' }, 403)
      }
      return reply(comments.get(n) ?? [])
    }
    if (m[3] === '.diff') return new Response('diff --git a/src.ts b/src.ts\n+++ b/src.ts\n+return true\n')
    if (m[3] === '/reviews')
      return reply(
        n === 2 && approved
          ? [
              {
                id: 81,
                state: 'APPROVED',
                user: { login: 'reviewer' },
                commit_id: '2'.repeat(40),
                official: true,
                stale: false,
                dismissed: false,
              },
            ]
          : [],
      )
    if (n === 4 && badData) return reply({}, 404)
    if (n === 5 && req.headers.get('authorization') === 'token local-reviewer' && fifth === 'b') {
      while (holdB) await Bun.sleep(25)
    }
    return reply({
      number: n,
      state: 'open',
      draft: false,
      merged: false,
      head: { sha: (n === 5 ? fifth : n === 2 ? second : String(n)).repeat(40), ref: 'feature' },
      base: {
        ref: n === 2 && retarget ? 'release' : 'main',
        sha: (n === 2 && retarget ? 'e' : 'f').repeat(40),
        repo,
      },
    })
  },
})
const services: ReturnType<typeof Bun.spawn>[] = []
const env = {
  PATH: process.env.PATH,
  HOME: data,
  SDLC_ROOT: data,
  SDLC_BRIDGE_PORT: '18904',
  SDLC_REVIEW_PORT: '18905',
  NATS_URL: process.env.NATS_URL,
  REDIS_URL: process.env.REDIS_URL,
  A2A_INBOX_DB: data + '/inbox.db',
  A2A_STREAM_MAX_BYTES: '8388608',
  A2A_TRANSPORT_AUTH: 'none',
  ALLOYIUM_KNOWLEDGE_DIR: process.cwd() + '/knowledge',
  SDLC_BRIDGE_BIND: '127.0.0.1',
  FORGE_URL: fixture.url.origin,
  BRAIN_URL: fixture.url.origin,
}
function start(file: string) {
  const fd = Bun.file(data + '/' + file + '.log')
  const handle = Bun.spawn([process.execPath, '--no-env-file', './portable/' + file + '.ts'], {
    cwd: process.cwd(),
    env,
    stdout: fd,
    stderr: fd,
  })
  services.push(handle)
  return handle
}
const bridge = 'http://127.0.0.1:' + env.SDLC_BRIDGE_PORT
const worker = 'http://127.0.0.1:' + env.SDLC_REVIEW_PORT
async function status(u: string) {
  try {
    return (await fetch(u + '/health', { signal: AbortSignal.timeout(900) })).status
  } catch {
    return 0
  }
}
async function wait(label: string, fn: () => any, ms = 14000) {
  const start = Date.now()
  do {
    if (await fn()) return
    await Bun.sleep(100)
  } while (Date.now() - start < ms)
  for (const service of ['forge-events','sdlc-review']) {
    for (const line of readFileSync(data+'/'+service+'.log','utf8').split('\n').slice(-12)) {
      try {
        const {stage,decision,error_code,http_status,pr} = JSON.parse(line)
        console.error({service,stage,decision,error_code,http_status,pr})
      } catch {}
    }
  }
  console.error({notes:logs.notes.length, comments:logs.comments.length, tries:logs.tries})
  throw Error('timeout ' + label)
}
async function signal(n: number, head?: string) {
  const body = JSON.stringify({
    repository: repo,
    action: head ? 'synchronized' : undefined,
    pull_request: { number: n, head: head ? { sha: head } : undefined },
  })
  const sig = createHmac('sha256', key).update(body).digest('hex')
  const res = await fetch(bridge + '/hooks/forgejo', {
    method: 'POST',
    headers: {
      'x-forgejo-signature': sig,
      'x-forgejo-delivery': randomUUID(),
      'x-forgejo-event': 'pull_request',
    },
    body,
  })
  assert.equal(res.status, 202)
}
async function receiverProof(mode: string) {
  const proc = Bun.spawn([process.execPath, '--no-env-file', 'portable/event-check.ts', 'hook-' + mode], {
    env,
    stdout: 'pipe',
  })
  const answer = (await new Response(proc.stdout).text()).trim()
  assert.equal(await proc.exited, 0)
  assert.match(answer, /^[0-9a-f]{32}$/)
  return answer
}
async function control(...args: string[]) {
  const proc = Bun.spawn([process.execPath, '--no-env-file', 'portable/control.ts', ...args], {
    env,
    stdout: 'pipe',
  })
  const answer = await new Response(proc.stdout).text()
  assert.equal(await proc.exited, 0)
  return JSON.parse(answer)
}
const nc = await connect({ servers: process.env.NATS_URL })
try {
  start('forge-events')
  await wait('bridge', async () => (await status(bridge)) === 200)
  const worker1 = start('sdlc-review')
  await wait('reviewer', async () => (await status(worker)) === 200)
  const jm = await nc.jetstreamManager()
  const info = () => jm.consumers.info('FORGEJO_EVENTS', 'alloyium-code-review')
  await signal(1)
  await wait('first failure', () => logs.tries > 0)
  await signal(2)
  await wait('both messages', async () => (await jm.streams.info('FORGEJO_EVENTS')).state.messages >= 2)
  await wait('unblocked neighbor', () => logs.notes.length === 1)
  assert.deepEqual(logs.comments, [2])
  await receiverProof('open')
  assert.equal(await ready(worker), 503)
  const parked = await control('status')
  assert.equal(parked.parked, 1)
  assert.equal(parked.jobs[0].reason, 'forgejo_403')
  assert.equal(logs.tries, 1)
  assert.equal((await info()).num_pending, 0)
  failed = false
  assert.equal(await control('replay', parked.jobs[0].id), true)
  assert.equal(await control('replay', parked.jobs[0].id), false)
  await wait('replayed', () => logs.notes.length === 2)
  assert.deepEqual(logs.comments, [2, 1])
  await wait('ready', async () => (await ready(worker)) === 200)
  console.log('403 isolated, durably parked and replayed once')
  brainOK = false
  await signal(3)
  await wait('third comment', () => logs.comments.includes(3))
  const l = ledger(data + '/reviews.sqlite3')
  await wait('checkpoint', () =>
    l.db.query("SELECT 1 FROM jobs WHERE num=3 AND stage='brain' AND tries>0").get(),
  )
  worker1.kill()
  await worker1.exited
  brainOK = true
  start('sdlc-review')
  await wait('restart', async () => (await status(worker)) === 200)
  await wait('third note', () => logs.notes.length === 3)
  assert.ok(logs.notes[2].includes('Outcome commented.'))
  assert.equal(comments.get(3)?.length, 1)
  console.log('Brain recovery after process restart preserved the original result')
  badData = true
  await signal(4)
  const db = new Database(data + '/spool/events.sqlite3', { readonly: true })
  await wait('404 parked', () => db.query('SELECT 1 FROM blocked WHERE num=4').get(), 20000)
  assert.equal(await ready(bridge), 503)
  for (let i = 0; i < 3; i++) await signal(4)
  assert.equal(
    (db.query('SELECT count(*) AS n FROM hints WHERE num=4 AND due IS NOT NULL').get() as any).n,
    0,
  )
  badData = false
  assert.equal(await control('reobserve', '4'), 'queued')
  await wait('404 restored', () => logs.comments.includes(4))
  assert.equal(await ready(bridge), 200)
  db.close()
  // B is observed and queued. Delay the reviewer's live read until the PR is at C.
  const count = async () => (await jm.streams.info('FORGEJO_EVENTS')).state.messages
  const before = await count()
  const noteCount = () => logs.notes.filter((x) => x.includes(' #5 ')).length
  await signal(5)
  await wait('first A', () => noteCount() >= 1)
  fifth = 'b'
  await signal(5)
  await wait('B on broker', async () => (await count()) >= before + 2)
  fifth = 'c'
  await signal(5)
  await wait('C on broker', async () => (await count()) >= before + 3)
  holdB = false
  await wait('C reviewed', () => noteCount() >= 3)
  fifth = 'b'
  await signal(5)
  const spool = new Database(data + '/spool/events.sqlite3', { readonly: true })
  await wait('B observed again', () => {
    const rows = spool.query('select state from observed where num=5').get() as any
    const outbox = spool.query('select count(*) as n from outbox').get() as any
    return JSON.parse(rows.state).headSha === fifth.repeat(40) && outbox.n === 0
  })
  await wait('final B', () => noteCount() === 4)
  assert.equal((await count()) - before, 4)
  assert.deepEqual(
    fifthComments.map((x) => x.body.match(/Revision .([a-f0-9])/)?.[1]),
    ['a', 'c', 'b'],
  )
  spool.close()
  retarget = true
  await signal(2)
  await wait('retarget', () => comments.get(2)?.length === 2)
  assert.notEqual(comments.get(2)![0].body.split('<!--').pop(), comments.get(2)![1].body.split('<!--').pop())
  await signal(6)
  await wait('ambiguous POST recovered', () =>
    logs.notes.some((n) => n.includes(' #6 ') && n.includes('Outcome commented.')),
  )
  assert.equal(comments.get(6)?.length, 1)
  console.log('Retarget, skipped B returning and ambiguous comment POST passed')
  approved = true
  await signal(2)
  await wait('delayed owner', () => l.db.query("SELECT 1 FROM jobs WHERE reason='owner_unbound'").get())
  assert.deepEqual(await control('assign', '8', 'sample-owner', 'self', '{"backend":"pi"}'), { version: 1 })
  assert.equal(await control('start', '8'), 'observed')
  assert.equal(await control('start', '8'), 'already_started')
  assert.deepEqual(await control('bind', '8', '2'), { version: 1 })
  await wait('delivery', () =>
    l.db.query("SELECT 1 FROM sent WHERE owner='sample-owner' AND kind='verdict'").get(),
  )
  assert.deepEqual(
    await control('assign', '9', 'sample-owner', 'queued', '{"model":"test","effort":"high"}'),
    { version: 1 },
  )
  assert.equal(await control('start', '9'), 'queued')
  await wait('development', () =>
    l.db.query("SELECT 1 FROM sent WHERE owner='sample-owner' AND kind='development'").get(),
  )
  assert.equal((l.db.query('SELECT count(*) n FROM sent').get() as any).n, 2)
  assert.equal(l.summary().parked, 0)
  console.log('Self mode, queued dispatch and owner-only approval after delayed binding passed')
  await receiverProof('approval')
  const audit = new Database(data + '/spool/events.sqlite3')
  audit.exec('PRAGMA busy_timeout=5000')
  const startCount = await count()
  const numComments = comments.get(2)?.length ?? 0
  second = 'd'
  audit.run('INSERT INTO hints(delivery,num,received,due) VALUES(?,2,?,0)', 'sweep-race', Date.now())
  await wait('sweep got there first', () => comments.get(2)?.length === numComments + 1)
  const hint = audit.query("SELECT 1 FROM hook_receipts WHERE num=2 AND head=? AND kind='pr.synchronized'")
  assert.ok(!hint.get(second.repeat(40)))
  await signal(2, 'a'.repeat(40))
  assert.ok(!hint.get(second.repeat(40)))
  await signal(2, second.repeat(40))
  assert.ok(hint.get(second.repeat(40)))
  const receipt = await receiverProof('changed')
  await wait('sweep signed once', () =>
    logs.notes.some((s) => s.includes(receipt) && s.includes('via sweep')),
  )
  await wait('all coalesced', () => !audit.query('SELECT 1 FROM hints WHERE due IS NOT NULL').get())
  assert.equal(await count(), startCount + 1)
  assert.equal(comments.get(2)?.length, numComments + 1)
  audit.close()
  console.log('Matched a late authenticated webhook to the sweep revision without duplicating its review')
  l.db.close()
} finally {
  holdB = false
  for (const handle of services.reverse()) {
    if (handle.exitCode === null) handle.kill()
    await Promise.race([handle.exited, Bun.sleep(1500)])
    if (handle.exitCode === null) handle.kill('SIGKILL')
  }
  await nc.close()
  fixture.stop(true)
  redis.close()
  if (!process.env.KEEP_FIXTURE) rmSync(data, { recursive: true, force: true })
}
