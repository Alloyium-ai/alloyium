import { Database } from 'bun:sqlite'
import { canonical } from './quant_research_contract.ts'

/** Each dedicated core owns one scoped database on its durable volume. */
export class ResearchActionStore {
  private readonly db: Database
  constructor(path: string) {
    this.db = new Database(path, { create: true, strict: true })
    this.db.exec('PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; PRAGMA busy_timeout=5000')
    this.db.exec(`CREATE TABLE IF NOT EXISTS research_plans (
      hash TEXT PRIMARY KEY, conversation TEXT NOT NULL, body TEXT NOT NULL, state TEXT NOT NULL,
      approval TEXT, receipt TEXT, updated_at TEXT NOT NULL);
      CREATE TABLE IF NOT EXISTS research_decisions (
      envelope_id TEXT PRIMARY KEY, plan_hash TEXT NOT NULL, body TEXT NOT NULL);
      CREATE TABLE IF NOT EXISTS reviewer_inbound (
      id TEXT PRIMARY KEY, operator TEXT NOT NULL, conversation TEXT NOT NULL, body TEXT NOT NULL, reply TEXT);
      CREATE TABLE IF NOT EXISTS research_memory (
      id TEXT PRIMARY KEY, conversation TEXT NOT NULL, body TEXT NOT NULL);`)
  }
  close(): void { this.db.close() }
  transaction<T>(fn: () => T): T { return this.db.transaction(fn)() }
  plan(hash: string): any { return this.db.query('SELECT * FROM research_plans WHERE hash = ?').get(hash) }
  insert(hash: string, conversation: string, body: unknown, now: string): void {
    this.db.query("INSERT OR IGNORE INTO research_plans(hash,conversation,body,state,updated_at) VALUES (?,?,?,'proposed',?)")
      .run(hash, conversation, canonical(body), now)
  }
  update(hash: string, state: string, at: string, approval?: unknown, receipt?: unknown): void {
    this.db.query('UPDATE research_plans SET state=?, updated_at=?, approval=COALESCE(?,approval),receipt=COALESCE(?,receipt) WHERE hash=?')
      .run(state, at, approval === undefined ? null : canonical(approval), receipt === undefined ? null : canonical(receipt), hash)
  }
  decision(id: string): any { return this.db.query('SELECT * FROM research_decisions WHERE envelope_id=?').get(id) }
  insertDecision(id: string, hash: string, body: unknown): void {
    this.db.query('INSERT INTO research_decisions(envelope_id,plan_hash,body) VALUES (?,?,?)').run(id, hash, canonical(body))
  }
  inbound(id: string, operator: string, conversation: string, body: string): void {
    this.db.query('INSERT OR IGNORE INTO reviewer_inbound(id,operator,conversation,body) VALUES (?,?,?,?)').run(id, operator, conversation, body)
  }
  inboundRequest(id: string): any { return this.db.query('SELECT * FROM reviewer_inbound WHERE id=?').get(id) }
  replied(id: string, receipt: unknown): void { this.db.query('UPDATE reviewer_inbound SET reply=? WHERE id=?').run(canonical(receipt), id) }
  pendingReplies(afterRequestId?: string): unknown {
    return this.db.query('SELECT id,operator,conversation,body FROM reviewer_inbound WHERE reply IS NULL AND rowid > COALESCE((SELECT rowid FROM reviewer_inbound WHERE id=?),0) ORDER BY rowid LIMIT 16').all(afterRequestId ?? null)
  }
  remember(id: string, conversation: string, body: unknown): void {
    this.db.query('INSERT OR IGNORE INTO research_memory(id,conversation,body) VALUES (?,?,?)').run(id, conversation, canonical(body))
  }
  recall(conversation: string): unknown {
    return { plans: this.db.query('SELECT hash,body,state,approval,receipt FROM research_plans WHERE conversation=? ORDER BY updated_at DESC LIMIT 32').all(conversation),
      notes: this.db.query('SELECT id,body FROM research_memory WHERE conversation=? ORDER BY rowid DESC LIMIT 32').all(conversation) }
  }
}
