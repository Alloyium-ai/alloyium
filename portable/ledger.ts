import { Database } from 'bun:sqlite'
import { root } from './forge-common.ts'
import { retry, report } from './reliability.ts'

export const ledgerPath = (process.env.SDLC_LEDGER_DIR || root || '/tmp') + '/reviews.sqlite3'
export type Job = {
  id: string
  num: number
  subject: string
  bytes: Uint8Array
  created: number
  tries: number
  stage: string
  info: string
  status: string
  lane: string
  reason: string | null
}
export function ledger(path = ledgerPath) {
  const db = new Database(path, { create: true, strict: true })
  db.exec(`PRAGMA busy_timeout=5000; PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL;
    CREATE TABLE IF NOT EXISTS jobs(id TEXT PRIMARY KEY, num INTEGER, subject TEXT, bytes BLOB,
      created INTEGER, due INTEGER, tries INTEGER DEFAULT 0, stage TEXT DEFAULT 'review',info TEXT DEFAULT '{}',
      status TEXT DEFAULT 'pending', reason TEXT, lane TEXT, finished INTEGER);
    CREATE INDEX IF NOT EXISTS pending ON jobs(status,due);
    CREATE INDEX IF NOT EXISTS ordering ON jobs(num,lane,status);
    CREATE TABLE IF NOT EXISTS history(id TEXT, at INTEGER, stage TEXT, decision TEXT, reason TEXT);
    CREATE TABLE IF NOT EXISTS tickets(repo INTEGER,ticket INTEGER,owner TEXT,pub TEXT,mode TEXT,execution TEXT,
      version INTEGER,started INTEGER DEFAULT 0,PRIMARY KEY(repo,ticket));
    CREATE TABLE IF NOT EXISTS bindings(repo INTEGER,num INTEGER,ticket INTEGER,branch TEXT,PRIMARY KEY(repo,num));
    CREATE TABLE IF NOT EXISTS sent(id TEXT PRIMARY KEY,at INTEGER,owner TEXT,kind TEXT);
    CREATE TABLE IF NOT EXISTS assignments(repo INTEGER,ticket INTEGER,owner TEXT,revision INTEGER,at INTEGER);`)
  const ingest = db.prepare(`INSERT OR IGNORE INTO jobs(id,num,subject,bytes,created,due,lane,stage)
    VALUES(?,?,?,?,?,0,?,?)`)
  function accept(id: string, num: number, subject: string, bytes: Uint8Array, lane = 'review') {
    return ingest.run(id, num, subject, bytes, Date.now(), lane, lane).changes
  }
  function next() {
    return db
      .query(
        `SELECT j.* FROM jobs j WHERE j.status='pending' AND j.due<=?
      AND NOT EXISTS(SELECT 1 FROM jobs i WHERE i.num=j.num AND i.lane=j.lane AND i.status='pending' AND i.rowid<j.rowid)
      ORDER BY j.due,j.rowid LIMIT 1`,
      )
      .get(Date.now()) as Job | null
  }
  function checkpoint(j: Job, stage: string, info: object) {
    db.run('UPDATE jobs SET stage=?,info=? WHERE id=?', stage, JSON.stringify(info), j.id)
    j.stage = stage
  }
  const finish = db.transaction((j: Job, info: object) => {
    db.run(
      "UPDATE jobs SET status='done',finished=?,bytes=NULL,info=?,reason=NULL WHERE id=?",
      Date.now(),
      JSON.stringify(info),
      j.id,
    )
    db.run('INSERT INTO history VALUES(?,?,?,?,?)', j.id, Date.now(), j.stage, 'done', null)
  })
  const fail = db.transaction((j: Job, e: unknown, started: number) => {
    const plan = retry(e, j.tries + 1, Date.now() - j.created)
    db.run(
      'UPDATE jobs SET status=?,tries=tries+1,due=?,reason=? WHERE id=?',
      plan.decision === 'park' ? 'parked' : 'pending',
      Date.now() + plan.retry_after_ms,
      plan.reason,
      j.id,
    )
    db.run('INSERT INTO history VALUES(?,?,?,?,?)', j.id, Date.now(), j.stage, plan.decision, plan.reason)
    report(j.stage, { event_id: j.id, pr: j.num, duration_ms: Date.now() - started, ...plan }, e)
  })
  const replay = db.transaction((id: string) => {
    const row = db.query("SELECT stage FROM jobs WHERE id=? AND status='parked'").get(id) as any
    if (!row) return false
    db.run("UPDATE jobs SET status='pending',tries=0,due=0,reason=NULL,created=? WHERE id=?", Date.now(), id)
    db.run('INSERT INTO history VALUES(?,?,?,?,?)', id, Date.now(), row.stage, 'replay', null)
    return true
  })
  function summary() {
    const row = db
      .query(`SELECT count(*) n, min(created) oldest FROM jobs WHERE status='pending'`)
      .get() as any
    const { parked } = db.query("SELECT count(*) parked FROM jobs WHERE status='parked'").get() as any
    const { held } = db.query("SELECT count(*) held FROM jobs WHERE status='held'").get() as any
    return { pending: row.n, parked, held, oldest_ms: row.oldest ? Date.now() - row.oldest : 0 }
  }
  return { db, accept, next, checkpoint, finish, fail, replay, summary }
}
export type Ledger = ReturnType<typeof ledger>
