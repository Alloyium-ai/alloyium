import { AsyncLocalStorage } from 'node:async_hooks'
import { randomUUID } from 'node:crypto'
import { existsSync } from 'node:fs'
import { ledger, type Job } from './ledger.ts'
import { Failure, operation, report, health } from './reliability.ts'
import { agentKey, assign, bind, dispatchStart, start, ticket, verdict, type Send } from './tickets.ts'
import { RedisClient } from 'bun'
import { AckPolicy, connect, nanos } from 'nats'
import { A2AChannel } from '../src/transport/a2a-channel.ts'
import { BrainTools } from '../src/knowledge/brain_tools.ts'
import { registerPubkey, verifyRoundTrip } from '../onboard.ts'
import {
  FORGEJO_EVENT_STREAM as stream,
  FORGEJO_EVENT_SUBJECTS as filter,
} from '../portable/forge/forgejo_event_envelope.ts'
import { api, bot, durable, file, fullName, root, target } from './forge-common.ts'
import { guidance, modelConfig, review, reviewKinds, trusted } from './review-policy.ts'

const id = target()
const verifyKey = Buffer.from(file('/review/bridge.pub'), 'base64')
const forge = api(file('/review/token'))
const model = modelConfig()
const redis = new RedisClient(process.env.REDIS_URL!)
const brain = new BrainTools({ timeoutMs: 10000, writeSources:['sdlc'], readSources:['sdlc'] })
guidance()
await registerPubkey(redis, bot, file('/review/pub'))
if (!(await verifyRoundTrip(redis, bot, file('/review/seed')))) throw Error('Reviewer identity mismatch')
const ids = new AsyncLocalStorage<string>()
const channel = new A2AChannel(async () => {}, {
  enabled: true,
  genId: () => ids.getStore() ?? randomUUID(),
  agentId: bot,
  sigAlg: 'ed25519',
  transportAuth: 'none',
  signingKeyPath: root + '/review/seed',
  natsUrl: process.env.NATS_URL,
  redisUrl: process.env.REDIS_URL,
})
await channel.start()
if (!channel.isStarted()) throw Error('Signed reviewer unavailable')
const nc = await connect({ servers: process.env.NATS_URL, maxReconnectAttempts: -1 })
const manager = await nc.jetstreamManager()
await manager.consumers.add(stream, {
  durable_name: durable,
  filter_subject: filter,
  ack_policy: AckPolicy.Explicit,
  ack_wait: nanos(120_000),
  max_ack_pending: 1,
  max_deliver: -1,
})
const consumer = await nc.jetstream().consumers.get(stream, durable)
const messages = await consumer.consume({ max_messages: 1 })
// The JetStream handoff completes only after synchronous WAL commit. The worker retries
// side effects independently, in source order for each PR and delivery lane.
const l = ledger()
const reviewers = (process.env.ALLOYIUM_VERDICT_REVIEWERS ?? 'reviewer')
  .split(',')
  .map((s) => s.trim())
  .filter(Boolean)
const setting = process.env.ALLOYIUM_VERDICTS ?? 'on'
if (!['on', 'off'].includes(setting)) throw Error('Use on or off for verdict delivery')
const verdicts = setting === 'on'
if (verdicts)
  l.db.run("UPDATE jobs SET status='pending',created=? WHERE status='held' AND lane='verdict'", Date.now())
else l.db.run("UPDATE jobs SET status='held' WHERE lane='verdict' AND status='pending'")
const installation = operation(id, verifyKey.toString('hex'), file('/review/pub'))
l.db.exec('CREATE TABLE IF NOT EXISTS installation(id TEXT PRIMARY KEY)')
const installed = l.db.query('SELECT id FROM installation').get() as any
if (installed && installed.id !== installation) throw Error('Review ledger belongs to another installation')
l.db.run('INSERT OR IGNORE INTO installation VALUES(?)', installation)
if (process.env.ALLOYIUM_STARTER_OWNER && existsSync(root + '/target/sample.json')) {
  const sample = JSON.parse(file('/target/sample.json'))
  if (sample.repository !== id) throw Error('Starter enrollment mismatch')
  const agent = process.env.ALLOYIUM_STARTER_OWNER
  if (!ticket(l, id, sample.issue)) {
    assign(l, id, sample.issue, agent, await agentKey(redis, agent), 'self', null)
  }
  bind(l, id, sample.issue, sample.pull, sample.branch)
  if (ticket(l, id, sample.issue)?.version === 1) start(l, id, sample.issue)
}
let stopping = false,
  connected = true,
  receiving = true,
  lastProgress = Date.now(),
  checked = Date.now(),
  connectedDeps = true
let intakeOK = true
const stop = () => {
  stopping = true
  messages.stop()
}
process.on('SIGTERM', stop)
process.on('SIGINT', stop)
void (async () => {
  for await (const s of nc.status()) {
    if (s.type === 'disconnect') connected = false
    if (s.type === 'reconnect') connected = true
  }
})()
const probe = setInterval(async () => {
  try {
    const [info] = await Promise.all([consumer.info(), redis.send('PING', [])])
    connectedDeps = info.num_pending === 0 || Date.now() - lastProgress < 120000
    checked = Date.now()
  } catch {
    connectedDeps = false
  }
}, 10000)
Bun.serve({
  hostname: process.env.SDLC_REVIEW_BIND ?? '127.0.0.1',
  port: Number(process.env.SDLC_REVIEW_PORT || 8091),
  fetch: (req) =>
    health(req, !stopping && !nc.isClosed(), () => {
      const summary = l.summary()
      const ready =
        receiving &&
        connected &&
        connectedDeps &&
        intakeOK &&
        channel.isStarted() &&
        Date.now() - checked < 45000 &&
        !summary.parked &&
        summary.oldest_ms < 120000
      return { ready, ...summary, connected, last_progress: lastProgress, receiving }
    }),
})
const send: Send = async (to, body, key, thread) => {
  const res = await ids.run(key, () => channel.callTool('a2a_send', { type: 'msg', to, body, thread }))
  const answer = JSON.parse(res.content[0].text)
  if (res.isError || !answer.ok || answer.id !== key) throw new Failure('a2a_unavailable')
}
async function run(j: Job) {
  if (j.lane === 'start') {
    l.finish(j, { result: await dispatchStart(l, j, redis, send) })
    return
  }
  const event = await trusted(j.bytes, j.subject, id, verifyKey)
  if (!event) throw new Failure('untrusted_event', false)
  const pr = event.pr!
  const info = JSON.parse(j.info)
  const receipt = 'alloyium:sdlc:handled:' + event.event_id
  if (j.lane === 'verdict') {
    if (!verdicts) throw new Failure('verdict_disabled', false)
    const result = await verdict(l, event, forge, redis, send, reviewers)
    l.finish(j, { result })
    report('verdict', { event_id: event.event_id, pr: j.num, result })
    return
  }
  if (j.stage === 'review' || j.stage === 'posting') {
    if (j.stage === 'review' && (await redis.get(receipt))) {
      l.finish(j, { result: 'recorded' })
      return
    }
    const posting = j.stage === 'posting'
    const result = reviewKinds.has(event.event_type)
      ? await review(forge, event, model, info, (data) => l.checkpoint(j, 'posting', data))
      : 'recorded'
    info.result = posting && result === 'already reviewed' ? 'commented' : result
    l.checkpoint(j, 'brain', info)
  }
  const title = fullName + ' #' + pr.number + ' · ' + event.event_type
  const body =
    title +
    ' at commit ' +
    pr.head_sha +
    ' via ' +
    event.source.via +
    '. Outcome ' +
    info.result +
    '. Event ' +
    event.event_id +
    '.' +
    (info.mode ? ' Mode ' + info.mode + '. Coverage ' + (info.partial ? 'partial' : 'full') + '.' : '') +
    (info.comment ? ' Comment ' + info.comment + '.' : '')
  if (j.stage === 'brain') {
    const note = await brain.callTool('a2a_remember', {
      source: 'sdlc',
      slug: 'events/' + event.event_id,
      title,
      body,
      tags: ['forgejo', 'sdlc'],
    }, {agentId:bot})
    const value = JSON.parse(note.content[0].text)
    if (note.isError || !value.ok) {
      // An interrupted checkpoint may already have committed the exact audit note.
      const existing = await brain.callTool('a2a_brain_get', {source:'sdlc', slug:'events/'+event.event_id})
      const saved = !existing.isError && JSON.parse(existing.content[0].text).markdown
      if (!saved || !saved.split('\n').some((line:string) => line.trim() === body)) {
      const status = /\bhttp_([45][0-9]{2})\b/.exec(String(value.error))?.[1]
      throw new Failure('brain_unavailable', true, status ? Number(status) : undefined)
      }
    }
    l.checkpoint(j, 'topic', info)
  }
  if (j.stage === 'topic') {
    await send('topic:sdlc', body, operation('topic', id, event.event_id), 'pr-' + id + '-' + pr.number)
    l.checkpoint(j, 'receipt', info)
  }
  if (j.stage !== 'receipt') throw new Failure('invalid_stage', false)
  await redis.send('SET', [receipt, '1', 'EX', String(31 * 86400)])
  l.finish(j, info)
  report('completed', {
    repo_id: id,
    pr: pr.number,
    event_id: event.event_id,
    kind: event.event_type,
    result: info.result,
    mode: info.mode,
    attempt: j.tries + 1,
    duration_ms: Date.now() - j.created,
  })
}
async function work() {
  let maintenance = 0
  while (!stopping) {
    if (Date.now() >= maintenance) {
      maintenance = Date.now() + 3600000
      l.db.run("DELETE FROM jobs WHERE status='done' AND finished<?", Date.now() - 32 * 86400000)
      l.db.run('DELETE FROM history WHERE at<?', Date.now() - 90 * 86400000)
    }
    const j = l.next()
    if (!j) {
      await Bun.sleep(100)
      continue
    }
    const begin = Date.now()
    try {
      await run(j)
    } catch (e) {
      l.fail(j, e, begin)
    }
    lastProgress = Date.now()
  }
}
const persist = l.db.transaction((event: any, subject: string, data: Uint8Array) => {
  const num = event.pr.number
  l.accept(event.event_id, num, subject, data)
  if (['review.approved', 'review.changes_requested'].includes(event.event_type)) {
    const key = operation('owner', event.event_id)
    l.accept(key, num, subject, data, 'verdict')
    if (!verdicts) l.db.run("UPDATE jobs SET status='held' WHERE id=? AND status='pending'", key)
  }
})
console.log('Signed PR reviewer ready', model ? 'with model' : 'with local checks')
console.log(
  'Open http://alloyium.localhost:8088 and use docker compose run --rm --no-deps first-login to retrieve initial credentials once.',
)
let crashed = false
const worker = work().catch((e) => {
  report('scheduler', { decision: 'restart' }, e)
  crashed = true
  stop()
})
try {
  for await (const msg of messages) {
    const event = await trusted(msg.data, msg.subject, id, verifyKey)
    if (!event) {
      report('intake', { decision: 'rejected' })
      msg.term()
      continue
    }
    try {
      persist(event, msg.subject, msg.data)
      intakeOK = true
      msg.ack()
      lastProgress = Date.now()
    } catch (e) {
      intakeOK = false
      report('persist', { event_id: event.event_id, pr: event.pr!.number, decision: 'retry' }, e)
      msg.nak(3000)
    }
  }
} finally {
  crashed = crashed || !stopping
  receiving = false
  stopping = true
  clearInterval(probe)
  await worker
  l.db.close()
  await channel.stop()
  await nc.close()
  redis.close()
}
process.exit(crashed ? 1 : 0)
