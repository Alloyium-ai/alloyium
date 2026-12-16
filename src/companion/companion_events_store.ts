import { createCipheriv, createDecipheriv, createHmac, randomBytes, timingSafeEqual } from 'node:crypto'
import { constants } from 'node:fs'
import { open } from 'node:fs/promises'
import { dirname } from 'node:path'
import { A2AInboxStore, type InboxMessageRow } from '../transport/a2a_inbox_store.ts'
import { readTunnelSecretFile } from './tunnel_secret_file.ts'
import { canonicalJson } from '../runtime/runtime_config_plane.ts'

export type EventSubscription = {
  id: string; owner: string; name: string; arguments: Record<string, string>; url: string;
  secret: string; previous_secret: string | null; rotation_until: number; verified_until: number;
  expires_at: number | null; cursor: number; attempts: number; next_attempt: number;
  state: 'active' | 'stopped'; stop_reason: string | null; generation: string;
}

/** The private key and encrypted subscription records survive a core restart. */
export async function openEventStore(dbPath: string, keyPath: string): Promise<CompanionEventStore> {
  try {
    const file = await open(keyPath, constants.O_WRONLY | constants.O_CREAT | constants.O_EXCL | constants.O_NOFOLLOW, 0o600)
    try { await file.writeFile(randomBytes(32).toString('base64')); await file.sync() } finally { await file.close() }
    const directory = await open(dirname(keyPath), constants.O_RDONLY | constants.O_DIRECTORY | constants.O_NOFOLLOW)
    try { await directory.sync() } finally { await directory.close() }
  } catch (error) { if ((error as NodeJS.ErrnoException).code !== 'EEXIST') throw error }
  const key = Buffer.from((await readTunnelSecretFile(keyPath, 256)).trim(), 'base64')
  if (key.length !== 32) throw new Error('event_state_key_invalid')
  return new CompanionEventStore(new A2AInboxStore(dbPath), key)
}

export class CompanionEventStore {
  constructor(readonly inbox: A2AInboxStore, private readonly key: Buffer) {
    inbox.db.exec('PRAGMA synchronous = FULL')
    inbox.db.exec(`CREATE TABLE IF NOT EXISTS mcp_event_subscription (
      id TEXT PRIMARY KEY, owner TEXT NOT NULL, state TEXT NOT NULL, record TEXT NOT NULL
    ); CREATE INDEX IF NOT EXISTS mcp_event_subscription_owner ON mcp_event_subscription(owner,state);
    CREATE TABLE IF NOT EXISTS mcp_event_subscription_mutation (
      id TEXT PRIMARY KEY, owner TEXT NOT NULL, generation TEXT NOT NULL
    );`)
  }

  private seal(secret: string): string {
    const nonce = randomBytes(12), cipher = createCipheriv('aes-256-gcm', this.key, nonce)
    return Buffer.concat([nonce, cipher.update(secret, 'utf8'), cipher.final(), cipher.getAuthTag()]).toString('base64')
  }

  private unseal(encoded: string): string {
    const bytes = Buffer.from(encoded, 'base64'), cipher = createDecipheriv('aes-256-gcm', this.key, bytes.subarray(0, 12))
    cipher.setAuthTag(bytes.subarray(-16))
    return Buffer.concat([cipher.update(bytes.subarray(12, -16)), cipher.final()]).toString('utf8')
  }

  save(subscription: EventSubscription): void {
    const record = { ...subscription, secret: this.seal(subscription.secret),
      previous_secret: subscription.previous_secret ? this.seal(subscription.previous_secret) : null }
    this.inbox.db.query('INSERT INTO mcp_event_subscription(id,owner,state,record) VALUES(?,?,?,?) ON CONFLICT(id) DO UPDATE SET state=excluded.state,record=excluded.record')
      .run(subscription.id, subscription.owner, subscription.state, canonicalJson(record))
  }

  get(id: string): EventSubscription | null {
    const row = this.inbox.db.query('SELECT record FROM mcp_event_subscription WHERE id=?').get(id) as { record: string } | null
    if (!row) return null
    const subscription = JSON.parse(row.record) as EventSubscription
    return { ...subscription, secret: this.unseal(subscription.secret),
      previous_secret: subscription.previous_secret ? this.unseal(subscription.previous_secret) : null }
  }

  /** A tombstone fences an older initial verification even when no subscription exists yet. */
  generation(id: string, owner: string): string | null {
    const row = this.inbox.db.query('SELECT owner,generation FROM mcp_event_subscription_mutation WHERE id=?').get(id) as
      { owner: string; generation: string } | null
    if (row && row.owner !== owner) throw new Error('tunnel_events_denied')
    return row?.generation ?? this.get(id)?.generation ?? null
  }

  private saveGeneration(id: string, owner: string, generation: string): void {
    this.inbox.db.query('INSERT INTO mcp_event_subscription_mutation(id,owner,generation) VALUES(?,?,?) ON CONFLICT(id) DO UPDATE SET generation=excluded.generation')
      .run(id, owner, generation)
  }

  commit(subscription: EventSubscription, expected: string | null, beforeCommit: () => void): boolean {
    return this.inbox.db.transaction(() => {
      if (this.generation(subscription.id, subscription.owner) !== expected) return false
      subscription.cursor = Math.max(subscription.cursor, this.get(subscription.id)?.cursor ?? 0)
      beforeCommit()
      this.save(subscription)
      this.saveGeneration(subscription.id, subscription.owner, subscription.generation)
      return true
    }).immediate()
  }

  stop(id: string, owner: string, generation: string, beforeCommit: () => void): void {
    this.inbox.db.transaction(() => {
      this.generation(id, owner)
      const subscription = this.get(id)
      beforeCommit()
      if (subscription) this.save({ ...subscription, state: 'stopped', stop_reason: 'unsubscribed', generation })
      this.saveGeneration(id, owner, generation)
    }).immediate()
  }

  active(owner: string): EventSubscription[] {
    const rows = this.inbox.db.query('SELECT id FROM mcp_event_subscription WHERE owner=? AND state=? ORDER BY id').all(owner, 'active') as { id: string }[]
    return rows.map(row => this.get(row.id)!)
  }

  update(id: string, generation: string, patch: Partial<EventSubscription>): boolean {
    return this.inbox.db.transaction(() => {
      const current = this.get(id)
      if (!current || current.generation !== generation || current.state !== 'active') return false
      this.save({ ...current, ...patch }); return true
    }).immediate()
  }

  bounds(owner: string): { first: number; last: number } {
    const row = this.inbox.db.query('SELECT MIN(rowid) AS first, MAX(rowid) AS last FROM a2a_inbox_message WHERE recipient=?').get(owner) as { first: number | null; last: number | null }
    return { first: row.first ?? 0, last: row.last ?? 0 }
  }

  next(owner: string, cursor: number): (InboxMessageRow & { sequence: number }) | null {
    return this.inbox.db.query('SELECT rowid AS sequence,* FROM a2a_inbox_message WHERE recipient=? AND rowid>? ORDER BY rowid LIMIT 1').get(owner, cursor) as any
  }

  cursor(owner: string, sequence: number): string {
    const body = Buffer.from(canonicalJson({ owner, sequence })).toString('base64url')
    return `${body}.${createHmac('sha256', this.key).update(`mcp-event-cursor:${body}`).digest('base64url')}`
  }

  sequence(owner: string, cursor: string): number {
    const [body, mac, extra] = cursor.split('.')
    if (!body || !mac || extra) throw new Error('invalid_event_cursor')
    const expected = Buffer.from(createHmac('sha256', this.key).update(`mcp-event-cursor:${body}`).digest('base64url'))
    const actual = Buffer.from(mac)
    if (expected.length !== actual.length || !timingSafeEqual(expected, actual)) throw new Error('invalid_event_cursor')
    const value = JSON.parse(Buffer.from(body, 'base64url').toString('utf8'))
    if (value.owner !== owner || !Number.isSafeInteger(value.sequence) || value.sequence < 0) throw new Error('invalid_event_cursor')
    return value.sequence
  }

  close(): void { this.inbox.close(); this.key.fill(0) }
}
