import { RedisClient } from 'bun'
import { Database } from 'bun:sqlite'
import { api, file, fullName, name, owner, root, target } from './forge-common.ts'
import { ledger } from './ledger.ts'
import { assign, agentKey, bind, numberOf, start, ticket } from './tickets.ts'
import { Failure, report } from './reliability.ts'

const [op, key, user, mode, json, expected] = process.argv.slice(2)
async function control() {
  if (op === 'bridge-status' || op === 'reobserve' || op === 'republish') {
    const db = new Database(root + '/spool/events.sqlite3', { strict: true })
    db.exec('PRAGMA busy_timeout=5000')
    try {
      if (op === 'bridge-status')
        return {
          blocked: db.query('SELECT * FROM blocked LIMIT 100').all(),
          publishes: db.query('SELECT * FROM publish_state WHERE due IS NULL LIMIT 100').all(),
        }
      if (op === 'republish')
        return db.run(
          'UPDATE publish_state SET created=?,due=0,tries=0,reason=NULL WHERE id=? AND due IS NULL',
          Date.now(),
          key,
        ).changes
      const num = numberOf(key)
      db.transaction(() => {
        db.run('DELETE FROM blocked WHERE num=?', num)
        db.run(
          'INSERT INTO hints(delivery,num,received,due) VALUES(?,?,?,0)',
          crypto.randomUUID(),
          num,
          Date.now(),
        )
      })()
      return 'queued'
    } finally {
      db.close()
    }
  }
  const l = ledger(),
    repo = target()
  try {
    if (op === 'status')
      return {
        ...l.summary(),
        jobs: l.db
          .query("SELECT id,num,lane,stage,tries,reason FROM jobs WHERE status='parked' LIMIT 100")
          .all(),
      }
    if (op === 'replay') return l.replay(key)
    if (op === 'history')
      return l.db.query('SELECT * FROM history WHERE id=? ORDER BY rowid DESC LIMIT 100').all(key)
    const num = numberOf(key)
    if (op === 'ticket') {
      const t = ticket(l, repo, num)
      if (!t) throw new Failure('missing_ticket', false)
      return {
        owner: t.owner,
        version: t.version,
        mode: t.mode,
        execution: JSON.parse(t.execution),
        started: t.started,
      }
    }
    const forge = api(file('/review/token'))
    if (op === 'assign' || op === 'start') {
      const issue = (await (await forge.request('/issues/' + num)).json()) as any
      if (issue.number !== num || issue.pull_request || issue.state !== 'open')
        throw new Failure('invalid_ticket', false)
      if (op === 'start') return start(l, repo, num)
      const redis = new RedisClient(process.env.REDIS_URL!)
      try {
        return {
          version: assign(
            l,
            repo,
            num,
            user,
            await agentKey(redis, user),
            mode,
            JSON.parse(json ?? 'null'),
            Number(expected ?? 0),
          ),
        }
      } finally {
        redis.close()
      }
    }
    if (op === 'bind') {
      const pr = numberOf(user)
      const live = await forge.reader.getPull(owner, name, pr)
      if (
        !live ||
        live.number !== pr ||
        live.repoId !== repo ||
        live.repoFullName !== fullName ||
        live.state !== 'open' ||
        live.merged ||
        !live.headRef
      )
        throw new Failure('invalid_pull', false)
      return { version: bind(l, repo, num, pr, live.headRef) }
    }
    throw new Failure('unknown_command', false)
  } finally {
    l.db.close()
  }
}
try {
  console.log(JSON.stringify(await control()))
} catch (e) {
  report('operator', { decision: 'failed' }, e)
  process.exitCode = 1
}
