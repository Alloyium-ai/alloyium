// Durable local spool of the forgejo-event-bridge (ticket 13658, design 3.2 and 3.4).
//
// One SQLite file on the service volume holds three tables:
// - inbox: one row per Forgejo delivery, keyed by the delivery UUID. The receiver answers 202 only
//   after this row is committed, so the receiver needs only its own disk.
// - observed: the last observed state of each (repository, object).
// - outbox: signed envelopes that wait for a JetStream acknowledgement, keyed by event id.
// The new observed state, the outbox rows and the processed inbox rows are written in one
// transaction, so a crash cannot publish a change twice or lose one.
import { Database } from 'bun:sqlite'
import { mkdirSync } from 'node:fs'
import { dirname } from 'node:path'

export type InboxState = 'pending' | 'processed' | 'ignored' | 'rejected' | 'failed'

export type DeliveryRecord = {
  deliveryUuid: string
  receivedAt: number
  event: string
  eventType: string
  repoId: number | null
  repoFullName: string | null
  object: string | null
  hintKind: string | null
  body: Uint8Array | null
  bodyBytes: number
  state: InboxState
  reason: string | null
}

export type InboxRow = DeliveryRecord & { rowid: number; attempts: number; nextAttemptAt: number }

/** `orderKey` groups the events that must reach the stream in commit order: one repository object (design 3.9). */
export type OutboxInsert = { eventId: string; eventType: string; via: string; orderKey: string; subject: string; payload: Uint8Array; state: 'pending' | 'refused'; reason: string | null }
export type OutboxRow = { seq: number; eventId: string; eventType: string; via: string; orderKey: string; subject: string; payload: Uint8Array; attempts: number }

export type CommitInput = {
  repoId: number
  object: string
  expectedVersion: number | null
  nextState: string | null
  outbox: OutboxInsert[]
  coalesceUpToRowid: number
  reason: string | null
  now: number
}

export type SpoolStats = {
  inbox: Record<InboxState, number>
  oldestPendingAgeMs: number | null
  outboxPending: number
  outboxRefused: number
  bodyBytes: number
}

const SCHEMA_VERSION = 2

// `body` is the last column, so a read of the other columns never walks the body's overflow pages.
// `inbox_totals` holds the row count and the body bytes of each state, kept by triggers, so the byte
// cap and the metrics read five rows instead of summing the inbox.
const SCHEMA = `
CREATE TABLE IF NOT EXISTS inbox (
  delivery_uuid TEXT PRIMARY KEY,
  received_at INTEGER NOT NULL,
  event TEXT NOT NULL,
  event_type TEXT NOT NULL,
  repo_id INTEGER,
  repo_full_name TEXT,
  object TEXT,
  hint_kind TEXT,
  body_bytes INTEGER NOT NULL,
  state TEXT NOT NULL CHECK (state IN ('pending', 'processed', 'ignored', 'rejected', 'failed')),
  reason TEXT,
  attempts INTEGER NOT NULL DEFAULT 0,
  next_attempt_at INTEGER NOT NULL DEFAULT 0,
  last_error TEXT,
  finished_at INTEGER,
  body BLOB
);
CREATE INDEX IF NOT EXISTS inbox_due ON inbox(state, next_attempt_at);
CREATE INDEX IF NOT EXISTS inbox_object ON inbox(repo_id, object, state);
CREATE INDEX IF NOT EXISTS inbox_finished ON inbox(finished_at, body_bytes) WHERE finished_at IS NOT NULL;
CREATE INDEX IF NOT EXISTS inbox_pending_age ON inbox(received_at) WHERE state = 'pending';
CREATE TABLE IF NOT EXISTS inbox_totals (state TEXT PRIMARY KEY, rows INTEGER NOT NULL, body_bytes INTEGER NOT NULL);
INSERT OR IGNORE INTO inbox_totals (state, rows, body_bytes) VALUES ('pending', 0, 0), ('processed', 0, 0), ('ignored', 0, 0), ('rejected', 0, 0), ('failed', 0, 0);
CREATE TRIGGER IF NOT EXISTS inbox_totals_insert AFTER INSERT ON inbox BEGIN
  UPDATE inbox_totals SET rows = rows + 1, body_bytes = body_bytes + NEW.body_bytes WHERE state = NEW.state;
END;
CREATE TRIGGER IF NOT EXISTS inbox_totals_delete AFTER DELETE ON inbox BEGIN
  UPDATE inbox_totals SET rows = rows - 1, body_bytes = body_bytes - OLD.body_bytes WHERE state = OLD.state;
END;
CREATE TRIGGER IF NOT EXISTS inbox_totals_update AFTER UPDATE OF state, body_bytes ON inbox BEGIN
  UPDATE inbox_totals SET rows = rows - 1, body_bytes = body_bytes - OLD.body_bytes WHERE state = OLD.state;
  UPDATE inbox_totals SET rows = rows + 1, body_bytes = body_bytes + NEW.body_bytes WHERE state = NEW.state;
END;
CREATE TABLE IF NOT EXISTS observed (
  repo_id INTEGER NOT NULL,
  object TEXT NOT NULL,
  state_json TEXT NOT NULL,
  version INTEGER NOT NULL,
  updated_at INTEGER NOT NULL,
  PRIMARY KEY (repo_id, object)
);
CREATE TABLE IF NOT EXISTS outbox (
  seq INTEGER PRIMARY KEY AUTOINCREMENT,
  event_id TEXT NOT NULL UNIQUE,
  event_type TEXT NOT NULL,
  via TEXT NOT NULL,
  order_key TEXT NOT NULL,
  subject TEXT NOT NULL,
  payload BLOB NOT NULL,
  created_at INTEGER NOT NULL,
  state TEXT NOT NULL,
  reason TEXT,
  attempts INTEGER NOT NULL DEFAULT 0,
  next_attempt_at INTEGER NOT NULL DEFAULT 0,
  published_at INTEGER,
  stream_seq INTEGER,
  duplicate INTEGER
);
CREATE INDEX IF NOT EXISTS outbox_due ON outbox(state, seq);
CREATE INDEX IF NOT EXISTS outbox_head ON outbox(order_key, state, seq);
CREATE INDEX IF NOT EXISTS outbox_done ON outbox(created_at) WHERE state != 'pending';
CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
`

/** The spool file has another schema version. The holder reports not ready and opens it again later. */
export class SpoolSchemaMismatch extends Error {
  constructor(readonly found: number) {
    super('spool_schema_mismatch')
    this.name = 'SpoolSchemaMismatch'
  }
}

export type PruneStep = { inbox: number; outbox: number; more: boolean }

/** The observed state changed under a commit. Only one worker runs per spool, so this is a defect signal. */
export class ObservedVersionConflict extends Error {
  constructor() {
    super('observed_version_conflict')
    this.name = 'ObservedVersionConflict'
  }
}

function toInboxRow(row: any): InboxRow {
  return {
    rowid: row.rowid,
    deliveryUuid: row.delivery_uuid,
    receivedAt: row.received_at,
    event: row.event,
    eventType: row.event_type,
    repoId: row.repo_id,
    repoFullName: row.repo_full_name,
    object: row.object,
    hintKind: row.hint_kind,
    body: row.body ? new Uint8Array(row.body) : null,
    bodyBytes: row.body_bytes,
    state: row.state,
    reason: row.reason,
    attempts: row.attempts,
    nextAttemptAt: row.next_attempt_at,
  }
}

export class ForgejoEventSpool {
  private readonly db: Database

  constructor(path: string) {
    if (path !== ':memory:') mkdirSync(dirname(path), { recursive: true })
    this.db = new Database(path, { create: true, strict: true })
    // WAL with FULL sync: a committed delivery survives a power loss, because Forgejo does not retry.
    this.db.exec('PRAGMA journal_mode = WAL')
    this.db.exec('PRAGMA synchronous = FULL')
    const found = (this.db.query('PRAGMA user_version').get() as { user_version: number }).user_version
    if (found !== 0 && found !== SCHEMA_VERSION) {
      this.db.close()
      throw new SpoolSchemaMismatch(found)
    }
    this.db.transaction(() => {
      this.db.exec(SCHEMA)
      this.db.exec(`PRAGMA user_version = ${SCHEMA_VERSION}`)
    })()
  }

  close(): void {
    this.db.close()
  }

  /** Insert one delivery. A second delivery with the same UUID is a duplicate and changes nothing. */
  recordDelivery(record: DeliveryRecord): 'inserted' | 'duplicate' {
    const result = this.db.query(`INSERT OR IGNORE INTO inbox
      (delivery_uuid, received_at, event, event_type, repo_id, repo_full_name, object, hint_kind, body, body_bytes, state, reason, finished_at)
      VALUES ($uuid, $received, $event, $eventType, $repoId, $repoFullName, $object, $hintKind, $body, $bodyBytes, $state, $reason, $finished)`).run({
      uuid: record.deliveryUuid,
      received: record.receivedAt,
      event: record.event,
      eventType: record.eventType,
      repoId: record.repoId,
      repoFullName: record.repoFullName,
      object: record.object,
      hintKind: record.hintKind,
      body: record.body,
      bodyBytes: record.bodyBytes,
      state: record.state,
      reason: record.reason,
      finished: record.state === 'pending' ? null : record.receivedAt,
    })
    return result.changes > 0 ? 'inserted' : 'duplicate'
  }

  /** The oldest pending delivery that is due now. */
  nextDue(now: number): InboxRow | null {
    const row = this.db.query(`SELECT rowid, * FROM inbox WHERE state = 'pending' AND next_attempt_at <= $now ORDER BY next_attempt_at, rowid LIMIT 1`).get({ now })
    return row ? toInboxRow(row) : null
  }

  /** Every pending delivery for the same object up to a row id: they are coalesced into one observation. */
  pendingForObject(repoId: number, object: string, upToRowid: number): InboxRow[] {
    return this.db.query(`SELECT rowid, * FROM inbox WHERE state = 'pending' AND repo_id = $repoId AND object = $object AND rowid <= $upTo ORDER BY rowid`)
      .all({ repoId, object, upTo: upToRowid }).map(toInboxRow)
  }

  maxRowid(): number {
    const row = this.db.query('SELECT COALESCE(MAX(rowid), 0) AS m FROM inbox').get() as { m: number }
    return row.m
  }

  /** Move a delivery later. `countAttempt` is false for a rate-limit deferral, which is not a fault. */
  defer(deliveryUuid: string, nextAttemptAt: number, error: string | null, countAttempt: boolean): void {
    this.db.query(`UPDATE inbox SET next_attempt_at = $next, last_error = COALESCE($error, last_error), attempts = attempts + $inc
      WHERE delivery_uuid = $uuid AND state = 'pending'`).run({ uuid: deliveryUuid, next: nextAttemptAt, error, inc: countAttempt ? 1 : 0 })
  }

  /** Finish a delivery without an observation (a fault that a retry cannot fix). */
  finish(deliveryUuid: string, state: Exclude<InboxState, 'pending'>, reason: string, now: number): void {
    this.db.query(`UPDATE inbox SET state = $state, reason = $reason, finished_at = $now
      WHERE delivery_uuid = $uuid AND state = 'pending'`).run({ uuid: deliveryUuid, state, reason, now })
  }

  getObserved(repoId: number, object: string): { state: string; version: number } | null {
    const row = this.db.query('SELECT state_json, version FROM observed WHERE repo_id = $repoId AND object = $object').get({ repoId, object }) as { state_json: string; version: number } | null
    return row ? { state: row.state_json, version: row.version } : null
  }

  private writeObserved(input: CommitInput): void {
    if (input.nextState === null) return
    if (input.expectedVersion === null) {
      const inserted = this.db.query('INSERT OR IGNORE INTO observed (repo_id, object, state_json, version, updated_at) VALUES ($repoId, $object, $state, 1, $now)')
        .run({ repoId: input.repoId, object: input.object, state: input.nextState, now: input.now })
      if (inserted.changes === 0) throw new ObservedVersionConflict()
      return
    }
    const updated = this.db.query(`UPDATE observed SET state_json = $state, version = version + 1, updated_at = $now
      WHERE repo_id = $repoId AND object = $object AND version = $version`).run({ repoId: input.repoId, object: input.object, state: input.nextState, now: input.now, version: input.expectedVersion })
    if (updated.changes === 0) throw new ObservedVersionConflict()
  }

  private insertOutbox(rows: OutboxInsert[], now: number): number {
    let inserted = 0
    const stmt = this.db.query(`INSERT OR IGNORE INTO outbox (event_id, event_type, via, order_key, subject, payload, created_at, state, reason)
      VALUES ($eventId, $eventType, $via, $orderKey, $subject, $payload, $now, $state, $reason)`)
    for (const row of rows) {
      inserted += stmt.run({ eventId: row.eventId, eventType: row.eventType, via: row.via, orderKey: row.orderKey, subject: row.subject, payload: row.payload, now, state: row.state, reason: row.reason }).changes
    }
    return inserted
  }

  /**
   * One transaction: compare-and-set the observed state, add the outbox rows (an event id that
   * exists is skipped), and finish every coalesced delivery. Returns the number of new outbox rows.
   */
  commitObservation(input: CommitInput): number {
    return this.db.transaction(() => {
      this.writeObserved(input)
      const inserted = this.insertOutbox(input.outbox, input.now)
      this.db.query(`UPDATE inbox SET state = 'processed', reason = $reason, finished_at = $now
        WHERE state = 'pending' AND repo_id = $repoId AND object = $object AND rowid <= $upTo`).run({ reason: input.reason, now: input.now, repoId: input.repoId, object: input.object, upTo: input.coalesceUpToRowid })
      return inserted
    })()
  }

  /**
   * The oldest pending row of each order key, when it is due. A row that waits for a retry holds back
   * the later rows of its key; the rows of other keys continue (design 3.9: order per pull request).
   */
  pendingHeads(now: number, limit: number): OutboxRow[] {
    return this.db.query(`SELECT o.seq, o.event_id, o.event_type, o.via, o.order_key, o.subject, o.payload, o.attempts FROM outbox o
      WHERE o.state = 'pending' AND o.next_attempt_at <= $now
        AND o.seq = (SELECT MIN(i.seq) FROM outbox i WHERE i.order_key = o.order_key AND i.state = 'pending')
      ORDER BY o.seq LIMIT $limit`)
      .all({ now, limit }).map((row: any) => ({ seq: row.seq, eventId: row.event_id, eventType: row.event_type, via: row.via, orderKey: row.order_key, subject: row.subject, payload: new Uint8Array(row.payload), attempts: row.attempts }))
  }

  markPublished(seq: number, ack: { streamSeq: number | null; duplicate: boolean }, now: number): void {
    this.db.query(`UPDATE outbox SET state = 'published', published_at = $now, stream_seq = $streamSeq, duplicate = $duplicate WHERE seq = $seq`)
      .run({ seq, now, streamSeq: ack.streamSeq, duplicate: ack.duplicate ? 1 : 0 })
  }

  deferOutbox(seq: number, nextAttemptAt: number): void {
    this.db.query('UPDATE outbox SET attempts = attempts + 1, next_attempt_at = $next WHERE seq = $seq').run({ seq, next: nextAttemptAt })
  }

  /** Body bytes held by all inbox rows, from the trigger-kept totals (five rows, no scan). */
  bodyBytes(): number {
    return (this.db.query('SELECT COALESCE(SUM(body_bytes), 0) AS b FROM inbox_totals').get() as { b: number }).b
  }

  /**
   * Delete up to `limit` finished inbox rows older than the cutoff, oldest first. The count comes from
   * RETURNING: `changes` would also count the inbox_totals rows the triggers update.
   */
  private pruneExpired(cutoff: number, limit: number): number {
    return this.db.query(`DELETE FROM inbox WHERE rowid IN
      (SELECT rowid FROM inbox WHERE finished_at IS NOT NULL AND finished_at < $cutoff ORDER BY finished_at LIMIT $limit) RETURNING rowid`).all({ cutoff, limit }).length
  }

  /** Delete the oldest finished rows that bring the body bytes under the cap, at most `limit` rows. */
  private pruneOverCap(maxBodyBytes: number, limit: number): number {
    let excess = this.bodyBytes() - maxBodyBytes
    if (excess <= 0 || limit <= 0) return 0
    const victims: number[] = []
    const candidates = this.db.query(`SELECT rowid, body_bytes FROM inbox WHERE finished_at IS NOT NULL ORDER BY finished_at LIMIT $limit`).all({ limit }) as { rowid: number; body_bytes: number }[]
    for (const row of candidates) {
      if (excess <= 0) break
      victims.push(row.rowid)
      excess -= row.body_bytes
    }
    const remove = this.db.query('DELETE FROM inbox WHERE rowid = $rowid')
    for (const rowid of victims) remove.run({ rowid })
    return victims.length
  }

  /** Delete up to `limit` published or refused outbox rows older than the cutoff. */
  private pruneOutbox(cutoff: number, limit: number): number {
    return this.db.query(`DELETE FROM outbox WHERE seq IN
      (SELECT seq FROM outbox WHERE state != 'pending' AND created_at < $cutoff ORDER BY created_at LIMIT $limit)`).run({ cutoff, limit }).changes
  }

  /**
   * One bounded prune step in one short transaction: at most `limit` inbox rows (retention first, then
   * the byte cap) and `limit` outbox rows. Pending rows are never deleted. The caller repeats the step
   * while `more` is true and yields to the event loop between steps, so intake never waits for a
   * whole prune.
   */
  pruneStep(now: number, retentionMs: number, maxBodyBytes: number, limit: number): PruneStep {
    return this.db.transaction(() => {
      const cutoff = now - retentionMs
      const expired = this.pruneExpired(cutoff, limit)
      const overCap = this.pruneOverCap(maxBodyBytes, limit - expired)
      const outbox = this.pruneOutbox(cutoff, limit)
      const inbox = expired + overCap
      const more = inbox >= limit || outbox >= limit || (overCap > 0 && this.bodyBytes() > maxBodyBytes)
      return { inbox, outbox, more }
    })()
  }

  stats(now: number): SpoolStats {
    const inbox: Record<InboxState, number> = { pending: 0, processed: 0, ignored: 0, rejected: 0, failed: 0 }
    let bodyBytes = 0
    for (const row of this.db.query('SELECT state, rows, body_bytes FROM inbox_totals').all() as { state: InboxState; rows: number; body_bytes: number }[]) {
      inbox[row.state] = row.rows
      bodyBytes += row.body_bytes
    }
    const oldest = this.db.query(`SELECT MIN(received_at) AS t FROM inbox WHERE state = 'pending'`).get() as { t: number | null }
    const outboxPending = (this.db.query(`SELECT COUNT(*) AS n FROM outbox WHERE state = 'pending'`).get() as { n: number }).n
    const outboxRefused = (this.db.query(`SELECT COUNT(*) AS n FROM outbox WHERE state = 'refused'`).get() as { n: number }).n
    return { inbox, oldestPendingAgeMs: oldest.t == null ? null : Math.max(0, now - oldest.t), outboxPending, outboxRefused, bodyBytes }
  }

  /** A write that proves the spool accepts a commit now. */
  probeWritable(now: number): boolean {
    try {
      this.db.query(`INSERT INTO meta (key, value) VALUES ('probe', $now) ON CONFLICT(key) DO UPDATE SET value = excluded.value`).run({ now: String(now) })
      return true
    } catch {
      return false
    }
  }
}
