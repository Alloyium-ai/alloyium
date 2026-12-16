import { Database } from 'bun:sqlite'
import { existsSync } from 'node:fs'
import { connect, DiscardPolicy, nanos, StorageType } from 'nats'
import {
  classifyDelivery,
  readBoundedBody,
  readDeliveryId,
  readEventHeaders,
  readSignature,
  signatureMatches,
} from '../portable/forge/forgejo_event_webhook.ts'
import {
  FORGEJO_EVENT_STREAM as stream,
  FORGEJO_EVENT_SUBJECTS,
  buildEnvelope,
  createEnvelopeSigner,
  encodeEnvelope,
  forgejoEventSubject,
  isoUtc,
  signEnvelope,
} from '../portable/forge/forgejo_event_envelope.ts'
import { Failure, report, retry, health } from './reliability.ts'
import { marker } from './revision.ts'
import { bot } from './forge-common.ts'
import { observeHint, prBlock } from '../portable/forge/forgejo_event_observe.ts'
import {
  api,
  file,
  fullName,
  maxHook,
  name,
  owner,
  publisher,
  pullHint,
  root,
  route,
  target,
} from './forge-common.ts'

type HookEvidence = { head: string; kind: string }
// Diagnostic metadata only. Payloads never select a branch, owner or review outcome.
// A sweep may see the commit before Forgejo delivers its authenticated hint.
function evidence(value: unknown, type: string): HookEvidence | undefined {
  const body = value as { action?: unknown; pull_request?: { head?: { sha?: unknown } } }
  const head = body.pull_request?.head?.sha
  if (typeof head !== 'string' || !/^(?:[a-f0-9]{40}|[a-f0-9]{64})$/.test(head)) return
  if (
    type === 'pull_request_sync' ||
    (typeof body.action === 'string' && ['synchronized', 'synchronize', 'synchronised'].includes(body.action))
  )
    return { head, kind: 'pr.synchronized' }
  if (type === 'pull_request_review_approved' || body.action === 'approved')
    return { head, kind: 'review.approved' }
  if (body.action === 'opened') return { head, kind: 'pr.opened' }
}
export function hookReceived(db: Database, num: number, head: string, kind: string, delivery: string | null) {
  if (delivery) return !!db.query('SELECT 1 FROM hints WHERE num=? AND delivery=?').get(num, delivery)
  return !!db.query('SELECT 1 FROM hook_receipts WHERE num=? AND head=? AND kind=?').get(num, head, kind)
}

export async function accept(
  request: Request,
  secret: Uint8Array,
  id: number,
  queue: (number: number, delivery: string, receipt?: HookEvidence) => void,
) {
  const signature = readSignature(request.headers)
  if (!signature.ok) return 401
  const body = await readBoundedBody(request, maxHook, 5000)
  if (!body.ok) return body.status
  if (!signatureMatches(body.body, signature.hex, [secret])) return 401
  const delivery = readDeliveryId(request.headers)
  const event = readEventHeaders(request.headers)
  if (!delivery || !event) return 400
  // Forgejo also emits comments for PRs. Never turn the bot's response into another job.
  if (event.eventType === 'pull_request_comment' || event.event === 'issue_comment') return 204
  let value: unknown
  try {
    value = JSON.parse(new TextDecoder().decode(body.body))
  } catch {
    return 400
  }
  const result = classifyDelivery(event.eventType, value)
  if (!result.ok) return result.reason === 'unknown_event_type' ? 204 : 400
  const { hint } = result
  if (hint.kind !== 'pr') return 204
  if (hint.repo.id !== id || hint.repo.fullName !== fullName) return 403
  if (!Number.isSafeInteger(hint.number)) return 400
  queue(hint.number!, delivery, evidence(value, event.eventType))
  return 202
}

// Commit the minimal hint before returning 202. Never spool the request body.
export function openSpool(path: string) {
  const db = new Database(path, { create: true, strict: true })
  db.exec(`PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL;
    CREATE TABLE IF NOT EXISTS hints (
      delivery TEXT PRIMARY KEY, num INTEGER, received INTEGER, due INTEGER, tries INTEGER DEFAULT 0);
    CREATE INDEX IF NOT EXISTS pending ON hints(due);
    CREATE TABLE IF NOT EXISTS observed (num INTEGER PRIMARY KEY, state TEXT);
    CREATE TABLE IF NOT EXISTS outbox (id TEXT PRIMARY KEY, subject TEXT, bytes BLOB);`)
  db.exec(`PRAGMA busy_timeout=5000;
    CREATE TABLE IF NOT EXISTS blocked(num INTEGER PRIMARY KEY, delivery TEXT, reason TEXT, at INTEGER);
    CREATE TABLE IF NOT EXISTS publish_state(id TEXT PRIMARY KEY,num INTEGER,created INTEGER,due INTEGER,tries INTEGER DEFAULT 0,reason TEXT);
    CREATE TABLE IF NOT EXISTS hook_receipts(delivery TEXT PRIMARY KEY,num INTEGER,head TEXT,kind TEXT,received INTEGER);
    CREATE INDEX IF NOT EXISTS receipt_lookup ON hook_receipts(num,head,kind);
    CREATE INDEX IF NOT EXISTS pending_pr ON hints(num,due);
    INSERT OR IGNORE INTO publish_state(id,num,created,due) SELECT id,0,unixepoch()*1000,0 FROM outbox;`)
  const insert = db.prepare('INSERT OR IGNORE INTO hints(delivery,num,received,due) VALUES(?,?,?,?)')
  let activeNumber = 0
  const enqueue = db.transaction((number: number, delivery: string, receipt?: HookEvidence) => {
    const now = Date.now()
    const pending = db.query('SELECT count(*) n FROM hints WHERE num=? AND due IS NOT NULL').get(number) as {
      n: number
    }
    const blocked = db.query('SELECT 1 FROM blocked WHERE num=?').get(number)
    // Keep one follow-up if the live read has already started.
    const skip = blocked || pending.n > (activeNumber === number && !delivery.startsWith('sweep-') ? 1 : 0)
    if (!skip || !delivery.startsWith('sweep-')) {
      const added = insert.run(delivery, number, now, skip ? null : now)
      if (added.changes && receipt)
        db.run(
          'INSERT OR IGNORE INTO hook_receipts VALUES(?,?,?,?,?)',
          delivery,
          number,
          receipt.head,
          receipt.kind,
          now,
        )
    }
  })
  const reading = (num: number) => {
    activeNumber = num
  }
  const commit = db.transaction(
    (
      delivery: string,
      num: number,
      next: unknown,
      events: { id: string; subject: string; bytes: Uint8Array }[],
    ) => {
      for (const e of events) {
        db.run('INSERT OR IGNORE INTO outbox VALUES (?,?,?)', e.id, e.subject, e.bytes)
        db.run(
          'INSERT OR IGNORE INTO publish_state(id,num,created,due) VALUES(?,?,?,0)',
          e.id,
          num,
          Date.now(),
        )
      }
      if (next) db.run('INSERT OR REPLACE INTO observed VALUES(?,?)', num, JSON.stringify(next))
      db.run('UPDATE hints SET due=NULL WHERE delivery=?', delivery)
    },
  )
  return { db, enqueue, commit, reading }
}

async function main() {
  const secret = Buffer.from(file('/hook/secret'))
  if (secret.length < 32) throw new Error('Invalid webhook key')
  const signer = await createEnvelopeSigner(
    publisher,
    Buffer.from(file('/bridge/seed')),
    Buffer.from(file('/bridge/pub')),
  )
  const forge = api(file('/bridge/reader'))
  const { db, enqueue, commit, reading } = openSpool(root + '/spool/events.sqlite3')
  const nc = await connect({ servers: process.env.NATS_URL, maxReconnectAttempts: -1 })
  const manager = await nc.jetstreamManager()
  const js = nc.jetstream()
  await manager.streams.add({
    name: stream,
    subjects: [FORGEJO_EVENT_SUBJECTS],
    storage: StorageType.File,
    max_bytes: 256 * 1024 * 1024,
    max_age: nanos(30 * 86400_000),
    max_msg_size: 128 * 1024,
    duplicate_window: nanos(10 * 60_000),
    discard: DiscardPolicy.New,
  })
  let active = true,
    connected = true,
    sweepOK = true,
    lastHook = 0,
    lastSweep = 0,
    lastRejection = 0,
    rejected = 0
  void (async () => {
    for await (const s of nc.status()) {
      if (s.type === 'disconnect') connected = false
      if (s.type === 'reconnect') connected = true
    }
  })()
  function readiness() {
    const stats = db
      .query(
        `SELECT (SELECT count(*) FROM blocked)+(SELECT count(*) FROM publish_state WHERE due IS NULL) parked,
      (SELECT count(*) FROM hints WHERE due IS NOT NULL)+(SELECT count(*) FROM outbox) pending,
      (SELECT min(t) FROM (SELECT received t FROM hints WHERE due IS NOT NULL UNION ALL SELECT created FROM publish_state)) oldest`,
      )
      .get() as any
    const age = stats.oldest ? Date.now() - stats.oldest : 0
    return {
      ready: connected && sweepOK && !stats.parked && age < 120000,
      parked: stats.parked,
      pending: stats.pending,
      oldest_ms: age,
      last_hook: lastHook,
      rejected,
      last_sweep: lastSweep,
      webhook: lastHook ? 'observed' : 'unverified',
    }
  }
  Bun.serve({
    hostname: process.env.SDLC_BRIDGE_BIND || '0.0.0.0',
    port: Number(process.env.SDLC_BRIDGE_PORT || 8090),
    maxRequestBodySize: maxHook,
    async fetch(req) {
      if (new URL(req.url).pathname !== route || req.method !== 'POST')
        return health(req, active && !nc.isClosed() && !nc.isDraining(), readiness)
      try {
        const status = await accept(req, secret, target(), enqueue)
        if (status === 202) lastHook = Date.now()
        else if (status >= 400) {
          rejected++
          if (Date.now() - lastRejection >= 10000) {
            lastRejection = Date.now()
            report('webhook', { status, decision: 'reject', rejected })
          }
        }
        return new Response(null, { status })
      } catch (err) {
        report('webhook', { decision: 'unavailable' }, err)
        return new Response(null, { status: 503 })
      }
    },
  })
  async function observe(num: number, delivery: string) {
    const id = target()
    const hint = pullHint(id, num)
    const previous = db.query('SELECT state FROM observed WHERE num=?').get(num) as { state: string } | null
    const observedAt = isoUtc(Date.now())!
    const result = await observeHint({
      reader: forge.reader,
      hint,
      prev: previous ? JSON.parse(previous.state) : null,
      observedAt,
      kinds: new Set(['pr']),
      maxLabels: 32,
    })
    if (result.outcome === 'not_found') throw new Failure('missing_pr', true, 404)
    if (result.outcome === 'repo_mismatch' || result.repoFullName !== fullName)
      throw new Failure('wrong_repository', false)
    const via = delivery.startsWith('sweep-') ? 'sweep' : 'webhook'
    if (
      via === 'sweep' &&
      !result.events.length &&
      result.next?.type === 'pr' &&
      result.next.state === 'open' &&
      !result.next.draft
    ) {
      const state = result.next
      const old = previous ? JSON.parse(previous.state) : {}
      const wanted = marker(id, num, state.headSha, state.baseRef, state.baseSha)
      let found = false
      for await (const c of forge.pages('/issues/' + num + '/comments')) {
        if (c.user?.login === bot && typeof c.body === 'string' && c.body.trimEnd().endsWith(wanted)) {
          found = true
          break
        }
      }
      if (!found) {
        state.missingSince = old.missingSince ?? Date.now()
        if (Date.now() - state.missingSince >= 120000) {
          const live = await forge.reader.getPull(owner, name, num)
          if (
            live &&
            live.repoId === id &&
            live.headSha === state.headSha &&
            live.baseRef === state.baseRef &&
            live.baseSha === state.baseSha
          ) {
            // Only one repair job per comparison generation until a receipt is seen.
            result.events.push({
              kind: 'pr.synchronized',
              pr: prBlock(live, 32),
              discriminator: 'repair|' + state.generation + '|' + state.missingSince,
              occurredAt: observedAt,
            })
          }
        }
      }
    }
    const events = []
    for (const event of result.events) {
      const env = await signEnvelope(
        buildEnvelope(
          {
            repo: { id, full_name: fullName },
            owner,
            name,
            object: hint.object,
            observedAt,
            instance: 'local',
            publisher,
            via,
            delivery: via === 'sweep' ? null : delivery,
          },
          event,
        ),
        signer,
      )
      events.push({
        id: env.event_id,
        bytes: encodeEnvelope(env),
        subject: forgejoEventSubject(owner, name, hint.object, event.kind),
      })
    }
    commit(delivery, num, result.next, events)
    if (events.length) console.log('Observed', via, 'PR', num, result.events.map((e) => e.kind).join(','))
  }
  async function sweep() {
    if (!existsSync(root + '/target/repo')) return
    // Re-read still-open observations as well, so missed closures are recovered.
    const numbers = new Set<number>()
    for (const row of db
      .query("SELECT num FROM observed WHERE json_extract(state,'$.state')='open'")
      .all() as { num: number }[])
      numbers.add(row.num)
    for await (const pr of forge.pages('/pulls?state=open'))
      if (Number.isSafeInteger(pr.number) && pr.number > 0) numbers.add(pr.number)
    const tick = Date.now()
    for (const num of numbers) enqueue(num, 'sweep-' + tick + '-' + num)
    db.run('DELETE FROM hints WHERE due IS NULL AND received<?', tick - 7 * 86400_000)
    db.run('DELETE FROM hook_receipts WHERE received<?', tick - 7 * 86400_000)
  }
  let nextSweep = Date.now() + 60_000
  console.log('Forgejo receiver ready')
  while (active) {
    if (Date.now() >= nextSweep) {
      nextSweep = Date.now() + 60_000
      try {
        await sweep()
        lastSweep = Date.now()
        if (!sweepOK) report('sweep', { decision: 'recovered' })
        sweepOK = true
      } catch (e) {
        sweepOK = false
        report('sweep', { decision: 'deferred' }, e)
      }
    }
    const row = db.query('SELECT * FROM hints WHERE due<=? ORDER BY due,rowid LIMIT 1').get(Date.now()) as {
      delivery: string
      num: number
      tries: number
    } | null
    if (row) {
      const begin = Date.now()
      reading(row.num)
      try {
        await observe(row.num, row.delivery)
        if (row.tries) report('observe', { pr: row.num, decision: 'recovered', attempt: row.tries + 1 })
      } catch (e) {
        const plan = retry(e, row.tries + 1, Date.now() - (row as any).received)
        db.transaction(() => {
          if (plan.decision === 'park') {
            db.run(
              'INSERT OR REPLACE INTO blocked VALUES(?,?,?,?)',
              row.num,
              row.delivery,
              plan.reason,
              Date.now(),
            )
            db.run('UPDATE hints SET due=NULL WHERE num=?', row.num)
          } else
            db.run(
              'UPDATE hints SET tries=tries+1,due=? WHERE delivery=?',
              Date.now() + plan.retry_after_ms,
              row.delivery,
            )
        })()
        report(
          'observe',
          { pr: row.num, delivery: row.delivery, duration_ms: Date.now() - begin, ...plan },
          e,
        )
      } finally {
        reading(0)
      }
    }
    const item = db
      .query(
        `SELECT o.*,p.num,p.tries,p.created FROM outbox o JOIN publish_state p ON p.id=o.id
      WHERE p.due<=? AND NOT EXISTS(SELECT 1 FROM publish_state q WHERE q.num=p.num AND q.rowid<p.rowid AND q.due IS NOT NULL)
      ORDER BY o.rowid LIMIT 1`,
      )
      .get(Date.now()) as any
    if (item) {
      try {
        const ack = await js.publish(item.subject, item.bytes, {
          msgID: item.id,
          expect: { streamName: stream },
        })
        if (ack.stream !== stream) throw new Failure('wrong_stream', false)
        db.transaction(() => {
          db.run('DELETE FROM outbox WHERE id=?', item.id)
          db.run('DELETE FROM publish_state WHERE id=?', item.id)
        })()
        if (item.tries) report('publish', { event_id: item.id, decision: 'recovered' })
      } catch (e) {
        const plan = retry(e, item.tries + 1, Date.now() - item.created)
        db.run(
          'UPDATE publish_state SET tries=tries+1,due=?,reason=? WHERE id=?',
          plan.decision === 'park' ? null : Date.now() + plan.retry_after_ms,
          plan.reason,
          item.id,
        )
        report('publish', { pr: item.num, event_id: item.id, ...plan }, e)
      }
    } else if (!row) await Bun.sleep(150)
    if (nc.isClosed()) active = false
  }
  process.exit(1)
}
if (import.meta.main) await main()
