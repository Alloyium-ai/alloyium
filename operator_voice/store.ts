import { Database } from 'bun:sqlite'
import { randomUUID } from 'node:crypto'
import { chmodSync, lstatSync } from 'node:fs'
import { dirname } from 'node:path'
import { VoiceError, type VoicePolicy } from './policy.ts'

export type RequestState = 'prepared' | 'published' | 'admitted' | 'running' | 'completed' | 'failed' | 'uncertain'
export type FleetRequest = { id: string; operator: string; peer: string; work: number; session: string; state: RequestState; output: string | null;created_at:number;updated_at:number;evidence_at:number }
export type Callback = { id: string; operator: string; peer: string; corr: string; work: number; question: string; state: string; channel: string | null; attempts: number; due: number; expires: number;event_at:number }
export const CALLBACK_BUDGET_WINDOW_MS=24*60*60*1000 // Definition of the rolling daily budget.

/** The private SQLite volume holds sessions, receipts, authentication budgets and callback state. */
export class VoiceStore {
  readonly db: Database
  constructor(path: string, busyTimeoutMs?: number) {
    const parent = lstatSync(dirname(path))
    if (!parent.isDirectory() || parent.uid !== process.getuid?.() || parent.mode & 0o077) throw new VoiceError('voice_state_directory_not_private')
    try {
      const current = lstatSync(path)
      if (!current.isFile() || current.isSymbolicLink() || current.uid !== process.getuid?.() || current.mode & 0o077) throw new VoiceError('voice_state_file_not_private')
    } catch(error) { if((error as NodeJS.ErrnoException).code!=='ENOENT')throw error }
    this.db = new Database(path, { create: true, strict: true })
    if(busyTimeoutMs!==undefined){if(!Number.isSafeInteger(busyTimeoutMs)||busyTimeoutMs<=0||busyTimeoutMs>2_147_483_647)throw new VoiceError('voice_storage_deadline_invalid');this.db.exec('PRAGMA busy_timeout='+busyTimeoutMs)}
    chmodSync(path, 0o600)
    try {
      this.db.exec('PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; PRAGMA foreign_keys=ON;')
      // Commit schema creation, backfill and indexes together under one writer lock.
      this.db.transaction(() => this.initializeSchema()).immediate()
    } catch (error) {
      this.db.close()
      throw error
    }
  }
  private initializeSchema(): void {
    this.db.exec(`
      CREATE TABLE IF NOT EXISTS sessions(operator TEXT PRIMARY KEY,id TEXT NOT NULL UNIQUE);
      CREATE TABLE IF NOT EXISTS turns(id INTEGER PRIMARY KEY,operator TEXT NOT NULL,role TEXT NOT NULL,body TEXT NOT NULL);
      CREATE TABLE IF NOT EXISTS calls(channel TEXT PRIMARY KEY,operator TEXT NOT NULL,authenticated_until INTEGER NOT NULL DEFAULT 0,generation INTEGER NOT NULL DEFAULT 0,closed INTEGER NOT NULL DEFAULT 0);
      CREATE TABLE IF NOT EXISTS auth(operator TEXT PRIMARY KEY,window_start INTEGER NOT NULL,attempts INTEGER NOT NULL,blocked_until INTEGER NOT NULL);
      CREATE TABLE IF NOT EXISTS requests(id TEXT PRIMARY KEY,operator TEXT NOT NULL,peer TEXT NOT NULL,work INTEGER NOT NULL,session TEXT NOT NULL,state TEXT NOT NULL,output TEXT);
      CREATE TABLE IF NOT EXISTS receipts(id TEXT PRIMARY KEY,request TEXT NOT NULL,schema TEXT NOT NULL);
      CREATE TABLE IF NOT EXISTS request_turns(request TEXT PRIMARY KEY,peer TEXT NOT NULL,session TEXT NOT NULL,turn TEXT NOT NULL,admission_receipt TEXT NOT NULL,terminal_receipt TEXT);
      CREATE TABLE IF NOT EXISTS callbacks(id TEXT PRIMARY KEY,operator TEXT NOT NULL,peer TEXT NOT NULL,corr TEXT NOT NULL,work INTEGER NOT NULL,question TEXT NOT NULL,state TEXT NOT NULL,channel TEXT,attempts INTEGER NOT NULL,due INTEGER NOT NULL,expires INTEGER NOT NULL,UNIQUE(peer,corr,operator));
      CREATE TABLE IF NOT EXISTS callback_attempts(id INTEGER PRIMARY KEY,operator TEXT NOT NULL,at INTEGER NOT NULL);
      CREATE TABLE IF NOT EXISTS decisions(id TEXT PRIMARY KEY,callback TEXT NOT NULL UNIQUE,peer TEXT NOT NULL,corr TEXT NOT NULL,body TEXT NOT NULL,state TEXT NOT NULL);
      CREATE TABLE IF NOT EXISTS callback_receipts(id TEXT PRIMARY KEY,callback TEXT NOT NULL UNIQUE,peer TEXT NOT NULL,corr TEXT NOT NULL,state TEXT NOT NULL);
      CREATE TABLE IF NOT EXISTS voice_metadata(name TEXT PRIMARY KEY,value INTEGER NOT NULL);
      CREATE TABLE IF NOT EXISTS audit(id INTEGER PRIMARY KEY,at INTEGER NOT NULL,event TEXT NOT NULL,reference TEXT NOT NULL);`)
    // Zero marks pre-timestamp records. It grants no freshness or replay authority.
    for(const [table,columns] of Object.entries({requests:['created_at','updated_at','evidence_at'],receipts:['created_at'],calls:['updated_at'],callbacks:['event_at'],audit:['last_at','repeats']})){
      const existing=new Set((this.db.query('PRAGMA table_info('+table+')').all() as {name:string}[]).map(row=>row.name))
      for(const column of columns)if(!existing.has(column))this.db.exec('ALTER TABLE '+table+' ADD COLUMN '+column+' INTEGER NOT NULL DEFAULT 0')
    }
    this.db.exec('UPDATE audit SET repeats=1,last_at=at WHERE repeats=0')
    this.db.exec(`CREATE INDEX IF NOT EXISTS voice_turn_history ON turns(operator,id);
      CREATE INDEX IF NOT EXISTS voice_callback_due ON callbacks(state,due,expires);
      CREATE INDEX IF NOT EXISTS voice_callback_budget ON callback_attempts(operator,at);
      CREATE INDEX IF NOT EXISTS voice_request_turn ON request_turns(peer,session,turn);
      CREATE INDEX IF NOT EXISTS voice_open_calls ON calls(closed,updated_at);
      CREATE INDEX IF NOT EXISTS voice_audit_event ON audit(event,reference,id);
      CREATE INDEX IF NOT EXISTS voice_request_age ON requests(updated_at);
      CREATE INDEX IF NOT EXISTS voice_receipt_age ON receipts(created_at);`)
  }
  close(): void { this.db.close() }
  recover(now=Date.now()): void {
    this.db.query('UPDATE calls SET closed=1,authenticated_until=0,generation=generation+1,updated_at=? WHERE closed=0').run(now)
    this.db.exec(`
      UPDATE requests SET state='uncertain' WHERE state='prepared';
      UPDATE decisions SET state='uncertain' WHERE state='sending';
      UPDATE callback_receipts SET state='uncertain' WHERE state='sending';`)
  }
  session(operator: string): string {
    this.db.query('INSERT OR IGNORE INTO sessions(operator,id) VALUES (?,?)').run(operator, randomUUID())
    return (this.db.query('SELECT id FROM sessions WHERE operator=?').get(operator) as { id: string }).id
  }
  openCall(channel: string, operator: string): void {
    this.session(operator)
    this.db.query('INSERT INTO calls(channel,operator,updated_at) VALUES (?,?,?)').run(channel, operator,Date.now())
  }
  authenticated(channel: string, now: number): { operator: string; generation: number; authenticated_until: number } {
    const row = this.db.query('SELECT * FROM calls WHERE channel=?').get(channel) as { operator: string; generation: number; authenticated_until: number; closed: number } | null
    if (!row || row.closed || row.authenticated_until <= now) throw new VoiceError('voice_authentication_required')
    return row
  }
  authorizeCall(channel: string, until: number): void { this.db.query('UPDATE calls SET authenticated_until=? WHERE channel=? AND closed=0').run(until, channel) }
  interrupt(channel: string): number {
    this.db.query('UPDATE calls SET generation=generation+1 WHERE channel=?').run(channel)
    return (this.db.query('SELECT generation FROM calls WHERE channel=?').get(channel) as { generation: number }).generation
  }
  endCall(channel: string): void { this.db.query('UPDATE calls SET closed=1,authenticated_until=0,generation=generation+1,updated_at=? WHERE channel=?').run(Date.now(),channel) }
  consumeAuth(operator: string, now: number, policy: VoicePolicy): boolean {
    return this.db.transaction(() => {
      let row = this.db.query('SELECT * FROM auth WHERE operator=?').get(operator) as { window_start: number; attempts: number; blocked_until: number } | null
      if (row && row.blocked_until > now) return false
      if (!row || row.window_start + policy.limits.authWindowMs <= now) row = { window_start: now, attempts: 0, blocked_until: 0 }
      row.attempts++
      row.blocked_until = row.attempts >= policy.limits.authMaxAttempts ? now + policy.limits.authLockMs : 0
      this.db.query('INSERT OR REPLACE INTO auth VALUES (?,?,?,?)').run(operator, row.window_start, row.attempts, row.blocked_until)
      return row.attempts <= policy.limits.authMaxAttempts
    })()
  }
  history(operator: string, limit: number): { role: string; content: string }[] {
    return (this.db.query('SELECT role,body AS content FROM (SELECT id,role,body FROM turns WHERE operator=? ORDER BY id DESC LIMIT ?) ORDER BY id').all(operator, limit) as { role: string; content: string }[])
  }
  append(operator: string, role: string, body: string, limit: number): void {
    this.db.transaction(() => {
      this.db.query('INSERT INTO turns(operator,role,body) VALUES (?,?,?)').run(operator, role, body)
      this.db.query('DELETE FROM turns WHERE operator=? AND id NOT IN (SELECT id FROM turns WHERE operator=? ORDER BY id DESC LIMIT ?)').run(operator, operator, limit)
    })()
  }
  prepare(operator: string, peer: string, work: number,now=Date.now(),maximumPending?:number): FleetRequest {
    const pending=(this.db.query("SELECT count(*) AS n FROM requests WHERE state NOT IN ('completed','failed')").get() as {n:number}).n
    if(maximumPending!==undefined&&pending>=maximumPending)throw new VoiceError('voice_request_queue_full')
    const row: FleetRequest = { id: randomUUID(), operator, peer, work, session: this.session(operator) + ':' + peer + ':' + work, state: 'prepared', output: null,created_at:now,updated_at:now,evidence_at:now }
    this.db.query('INSERT INTO requests(id,operator,peer,work,session,state,output,created_at,updated_at,evidence_at) VALUES (?,?,?,?,?,?,?,?,?,?)').run(row.id, operator, peer, work, row.session, row.state, null,now,now,now)
    return row
  }
  request(id: string): FleetRequest | null { return this.db.query('SELECT * FROM requests WHERE id=?').get(id) as FleetRequest | null }
  requestState(id: string, state: RequestState, output: string | null = null,now=Date.now(),evidenceAt=now): void {
    this.db.query('UPDATE requests SET state=?,output=COALESCE(?,output),updated_at=?,evidence_at=? WHERE id=?').run(state, output,now,evidenceAt,id)
  }
  receipt(id: string, request: string, schema: string,now=Date.now()): boolean {
    return this.db.query('INSERT OR IGNORE INTO receipts(id,request,schema,created_at) VALUES (?,?,?,?)').run(id, request, schema,now).changes === 1
  }
  bindTurn(row:FleetRequest,turn:string,evidence:string,now=Date.now()):boolean{
    const existing=this.db.query('SELECT turn FROM request_turns WHERE request=?').get(row.id) as {turn:string}|null
    if(existing && existing.turn!==turn)return false
    this.db.query('INSERT OR IGNORE INTO request_turns VALUES (?,?,?,?,?,NULL)').run(row.id,row.peer,row.session,turn,evidence)
    const terminal=this.db.query("SELECT r.state,r.output,t.terminal_receipt FROM request_turns t JOIN requests r ON r.id=t.request WHERE t.peer=? AND t.session=? AND t.turn=? AND t.terminal_receipt IS NOT NULL AND r.state IN ('completed','failed') LIMIT 1").get(row.peer,row.session,turn) as {state:RequestState;output:string|null;terminal_receipt:string}|null
    if(terminal){this.requestState(row.id,terminal.state,terminal.output,now);this.db.query('UPDATE request_turns SET terminal_receipt=? WHERE request=?').run(terminal.terminal_receipt,row.id)}
    return true
  }
  settleTurn(row:FleetRequest,turn:string,state:'completed'|'failed',output:string|null,evidence:string,now=Date.now()):void{
    for(const linked of this.db.query('SELECT r.id,r.state FROM requests r JOIN request_turns t ON t.request=r.id WHERE t.peer=? AND t.session=? AND t.turn=?').all(row.peer,row.session,turn) as {id:string;state:RequestState}[]){
      if(!['completed','failed'].includes(linked.state))this.requestState(linked.id,state,output,now)
      this.db.query('UPDATE request_turns SET terminal_receipt=COALESCE(terminal_receipt,?) WHERE request=?').run(evidence,linked.id)
    }
  }
  callback(operator: string, peer: string, corr: string, work: number, question: string, now: number, policy: VoicePolicy,eventAt=now): Callback {
    const previous = this.db.query('SELECT * FROM callbacks WHERE operator=? AND peer=? AND corr=?').get(operator, peer, corr) as Callback | null
    if (previous) return previous
    const pending = (this.db.query("SELECT count(*) AS n FROM callbacks WHERE state NOT IN ('answered','cancelled','expired')").get() as { n: number }).n
    if (pending >= policy.limits.maxPendingCallbacks) throw new VoiceError('voice_callback_queue_full')
    const id = randomUUID()
    this.db.transaction(()=>{
      this.db.query("INSERT INTO callbacks(id,operator,peer,corr,work,question,state,channel,attempts,due,expires,event_at) VALUES (?,?,?,?,?,?,'pending',NULL,0,?,?,?)").run(id, operator, peer, corr, work, question, now, eventAt + policy.callbacks.expiresMs,eventAt)
      this.db.query("INSERT INTO callback_receipts VALUES (?,?,?,?,'pending')").run(randomUUID(),id,peer,corr)
    })()
    return this.getCallback(id)!
  }
  getCallback(id: string): Callback | null { return this.db.query('SELECT * FROM callbacks WHERE id=?').get(id) as Callback | null }
  due(now: number): Callback[] {
    this.db.query("UPDATE callbacks SET state='expired' WHERE expires<=? AND state='pending'").run(now)
    return this.db.query("SELECT * FROM callbacks WHERE state='pending' AND due<=? AND expires>? ORDER BY due,id").all(now, now) as Callback[]
  }
  claimCallback(id: string, now: number, dayStart: number, policy: VoicePolicy): Callback | null {
    return this.db.transaction(() => {
      const row = this.getCallback(id)
      if (!row || row.state !== 'pending' || row.expires <= now || row.due > now) return null
      const count = (this.db.query('SELECT count(*) AS n FROM callback_attempts WHERE operator=? AND at>=?').get(row.operator, dayStart) as { n: number }).n
      if (row.attempts >= policy.limits.maxCallbackAttempts || count >= policy.limits.maxDailyCallbacks) return null
      this.db.query("UPDATE callbacks SET state='originating',channel=?,attempts=attempts+1,due=? WHERE id=?").run(policy.ari.channelPrefix + '-' + randomUUID(), now + policy.limits.callbackLeaseMs, id)
      this.db.query('INSERT INTO callback_attempts(operator,at) VALUES (?,?)').run(row.operator, now)
      return this.getCallback(id)
    })()
  }
  reconcileCallback(id: string, present: boolean, now: number, policy: VoicePolicy): void {
    const row = this.getCallback(id)
    if (!row || !['originating','ringing'].includes(row.state)) return
    if (present) this.db.query("UPDATE callbacks SET state='ringing' WHERE id=?").run(id)
    else if (row.due <= now) this.db.query("UPDATE callbacks SET state='pending',channel=NULL,due=? WHERE id=?").run(now + policy.limits.callbackRetryMs, id)
  }
  callbacksInFlight(): Callback[] { return this.db.query("SELECT * FROM callbacks WHERE state IN ('originating','ringing')").all() as Callback[] }
  answer(id: string, operator: string, body: string, now = Date.now()): string {
    return this.db.transaction(() => {
      const row = this.getCallback(id)
      if (!row || row.operator !== operator || row.expires<=now || row.state === 'cancelled' || row.state === 'expired') throw new VoiceError('voice_callback_not_owned')
      const previous = this.db.query('SELECT id FROM decisions WHERE callback=?').get(id) as { id: string } | null
      if (previous) return previous.id
      const decision = randomUUID()
      this.db.query("INSERT INTO decisions VALUES (?,?,?,?,?,'pending')").run(decision, id, row.peer, row.corr, body)
      this.db.query("UPDATE callbacks SET state='answered' WHERE id=?").run(id)
      return decision
    })()
  }
  audit(event: string, reference: string, now: number): void { this.db.query('INSERT INTO audit(at,event,reference,last_at,repeats) VALUES (?,?,?,?,1)').run(now,event,reference,now) }
  auditRepeated(event:string,reference:string,now:number):void{
    const previous=this.db.query('SELECT id FROM audit WHERE event=? AND reference=? ORDER BY id DESC LIMIT 1').get(event,reference) as {id:number}|null
    if(previous)this.db.query('UPDATE audit SET last_at=?,repeats=repeats+1 WHERE id=?').run(now,previous.id)
    else this.audit(event,reference,now)
  }
  callbackFloor():number{return (this.db.query("SELECT value FROM voice_metadata WHERE name='callback-event-floor'").get() as {value:number}|null)?.value??0}
  snapshot(target: string): void {
    if (!this.db.query('PRAGMA quick_check').get() || !target.startsWith('/')) throw new VoiceError('voice_snapshot_invalid')
    this.db.query('VACUUM INTO ?').run(target)
    chmodSync(target, 0o600)
  }
}
