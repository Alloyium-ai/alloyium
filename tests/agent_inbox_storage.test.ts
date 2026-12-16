import { expect, test } from 'bun:test'
import { mkdtempSync, rmSync, existsSync } from 'node:fs'
import { join } from 'node:path'
import { tmpdir } from 'node:os'
import { A2AInboxStore } from '../src/transport/a2a_inbox_store.ts'
import { migrateAgentInbox, prepareCoreInbox } from '../src/transport/agent_inbox_storage.ts'

const idle = { state: 'idle', queue_count: 0, active_count: 0, last_terminal: { delivered: true } }
function fixture() {
  const root = mkdtempSync(join(tmpdir(), 'agent-inbox-migrate-'))
  const source = join(root, 'legacy.sqlite3')
  const store = new A2AInboxStore(source)
  for (const agent of ['existing-agent', 'other-agent']) {
    store.store({ recipient: agent, envelope: { id: `message-${agent}`, from: 'sender', to: agent, type: 'msg', ts: new Date().toISOString(), body: `body-${agent}` } })
  }
  store.ack('existing-agent', 'message-existing-agent')
  store.markInjected('existing-agent', 'message-existing-agent')
  store.close()
  return { root, source, targetRoot: join(root, 'new') }
}

test('a fresh static peer gets a private parent directory before SQLite opens', () => {
  const root = mkdtempSync(join(tmpdir(), 'fresh-core-inbox-'))
  try {
    const target = prepareCoreInbox(root, 'static-peer')
    const store = new A2AInboxStore(target); store.close()
    expect(existsSync(target)).toBe(true)
  } finally { rmSync(root, { recursive: true, force: true }) }
})
test('an existing legacy inbox cannot silently become an empty new inbox', () => {
  const f = fixture()
  try { expect(() => prepareCoreInbox(f.targetRoot, 'existing-agent', f.source)).toThrow('agent_inbox_migration_required') }
  finally { rmSync(f.root, { recursive: true, force: true }) }
})
test('migration keeps delivery state and copies only the selected identity', () => {
  const f = fixture()
  try {
    const result = migrateAgentInbox(f.source, f.targetRoot, 'existing-agent', idle)
    expect(result.rows).toBe(1)
    expect(prepareCoreInbox(f.targetRoot, 'existing-agent', f.source)).toBe(result.target)
    const target = new A2AInboxStore(result.target), source = new A2AInboxStore(f.source)
    try {
      const row = target.read('existing-agent', 'message-existing-agent')!
      expect(row.handled).toBe(1); expect(row.injected).toBe(1)
      expect(target.list({ recipient: 'other-agent' }).messages).toEqual([])
      expect(source.list({ recipient: 'other-agent' }).messages).toHaveLength(1)
      expect(source.read('existing-agent', 'message-existing-agent')!.body).toBe(row.body)
    } finally { target.close(); source.close() }
    expect(() => migrateAgentInbox(f.source, f.targetRoot, 'existing-agent', idle)).toThrow('inbox_migration_target_exists')
  } finally { rmSync(f.root, { recursive: true, force: true }) }
})
test('a changed legacy inbox invalidates an earlier migration receipt', () => {
  const f = fixture()
  try {
    migrateAgentInbox(f.source, f.targetRoot, 'existing-agent', idle)
    const source = new A2AInboxStore(f.source)
    source.store({ recipient: 'existing-agent', envelope: { id: 'later', from: 'sender', to: 'existing-agent', type: 'msg', ts: new Date().toISOString(), body: 'later' } }); source.close()
    expect(() => prepareCoreInbox(f.targetRoot, 'existing-agent', f.source)).toThrow('agent_inbox_migration_required')
  } finally { rmSync(f.root, { recursive: true, force: true }) }
})
test('migration refuses running or unknown lifecycle state before writing', () => {
  const f = fixture()
  try {
    for (const state of [{ ...idle, state: 'running' }, { ...idle, active_count: 1 }, { ...idle, last_terminal: { delivered: false } }, null]) {
      expect(() => migrateAgentInbox(f.source, f.targetRoot, 'existing-agent', state)).toThrow('agent_inbox_migration_requires_idle')
      expect(existsSync(f.targetRoot)).toBe(false)
    }
  } finally { rmSync(f.root, { recursive: true, force: true }) }
})

test('migration bounds selected rows before it creates a serialized snapshot', () => {
  const f = fixture(), old = process.env.A2A_INBOX_MIGRATION_MAX_BYTES
  process.env.A2A_INBOX_MIGRATION_MAX_BYTES = '1'
  try {
    expect(() => migrateAgentInbox(f.source, f.targetRoot, 'existing-agent', idle)).toThrow('inbox_migration_size_limit')
    expect(existsSync(join(f.targetRoot, 'existing-agent', 'a2a-inbox.sqlite3'))).toBe(false)
  } finally {
    old === undefined ? delete process.env.A2A_INBOX_MIGRATION_MAX_BYTES : process.env.A2A_INBOX_MIGRATION_MAX_BYTES = old
    rmSync(f.root, { recursive: true, force: true })
  }
})

test('normal live inbox growth does not inherit migration copy limits', () => {
  const f = fixture(), old = process.env.A2A_INBOX_MIGRATION_MAX_ROWS
  try {
    const result = migrateAgentInbox(f.source, f.targetRoot, 'existing-agent', idle)
    const target = new A2AInboxStore(result.target)
    target.store({ recipient: 'existing-agent', envelope: { id: 'target-growth', from: 'sender', to: 'existing-agent', type: 'msg', ts: new Date().toISOString(), body: 'growth' } }); target.close()
    process.env.A2A_INBOX_MIGRATION_MAX_ROWS = '1'
    expect(prepareCoreInbox(f.targetRoot, 'existing-agent', f.source)).toBe(result.target)
  } finally {
    old === undefined ? delete process.env.A2A_INBOX_MIGRATION_MAX_ROWS : process.env.A2A_INBOX_MIGRATION_MAX_ROWS = old
    rmSync(f.root, { recursive: true, force: true })
  }
})

for (const version of [0, 1, 2, 3]) {
  test(`version ${version} data receives the same backfills as normal store migration`, async () => {
    const { Database } = await import('bun:sqlite')
    const { writeFileSync } = await import('node:fs')
    const root = mkdtempSync(join(tmpdir(), 'historical-inbox-'))
    const source = join(root, 'old.sqlite3'), normal = join(root, 'normal.sqlite3')
    const db = new Database(source)
    const envelope = { id: 'historical', from: 'sender', to: 'historical-agent', type: 'msg', ts: '2026-01-01T00:00:00.000Z', ttl_ms: 60000, body: JSON.stringify({ schema: 'fixture.v1', job_id: 'historical-job' }) }
    try {
      db.exec(`CREATE TABLE a2a_inbox_message (
        env_id TEXT NOT NULL, recipient TEXT NOT NULL, from_agent TEXT NOT NULL, to_agent TEXT NOT NULL,
        msg_type TEXT NOT NULL, thread TEXT, corr TEXT, ts TEXT NOT NULL, delivered_at TEXT NOT NULL,
        subject TEXT, body TEXT NOT NULL, attrs_json TEXT, raw_envelope TEXT NOT NULL,
        handled INTEGER NOT NULL DEFAULT 0, handled_at TEXT, PRIMARY KEY(recipient,env_id)
      ); PRAGMA user_version=${version}`)
      db.query('INSERT INTO a2a_inbox_message (env_id,recipient,from_agent,to_agent,msg_type,ts,delivered_at,body,raw_envelope) VALUES (?,?,?,?,?,?,?,?,?)').run(
        envelope.id, envelope.to, envelope.from, envelope.to, envelope.type, envelope.ts, envelope.ts, envelope.body, JSON.stringify(envelope),
      )
      writeFileSync(normal, db.serialize())
    } finally { db.close() }
    try {
      const expected = new A2AInboxStore(normal)
      const migrated = migrateAgentInbox(source, join(root, 'new'), 'historical-agent', idle)
      const actual = new A2AInboxStore(migrated.target)
      try {
        expect(actual.read('historical-agent', 'historical')).toEqual(expected.read('historical-agent', 'historical'))
        expect(actual.pendingInjection('historical-agent')).toEqual(expected.pendingInjection('historical-agent'))
      } finally { actual.close(); expected.close() }
    } finally { rmSync(root, { recursive: true, force: true }) }
  })
}
