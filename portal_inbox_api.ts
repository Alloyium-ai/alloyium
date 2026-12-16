#!/usr/bin/env bun
import { Database } from 'bun:sqlite'
import { timingSafeEqual } from 'node:crypto'
import { existsSync, mkdirSync, readFileSync } from 'node:fs'
import { dirname } from 'node:path'

type InboxFilters = {
  limit: number
  cursor?: string
  unread?: boolean
  archived?: boolean
  attention?: boolean
  thread?: string
  search?: string
}

type InboxMessage = {
  env_id: string
  recipient: string
  sender: string
  type: string
  thread: string | null
  corr: string | null
  ts: string
  ingest_ts: string
  body: string
  body_schema: string | null
  read: number
  archived: number
  attention_item_id: null
}

function json(body: unknown, status = 200): Response {
  return Response.json(body, { status, headers: { 'cache-control': 'no-store' } })
}

function cursorOf(row: InboxMessage): string {
  return Buffer.from(JSON.stringify([row.ingest_ts, row.env_id])).toString('base64url')
}

function decodeCursor(value?: string): [string, string] | null {
  if (!value) return null
  try {
    const parsed = JSON.parse(Buffer.from(value, 'base64url').toString())
    if (Array.isArray(parsed) && parsed.length === 2 && parsed.every(x => typeof x === 'string')) return parsed as [string, string]
  } catch { /* reject an invalid cursor */ }
  return null
}

export class PortalInboxStore {
  private readonly db: Database
  readonly agent: string

  constructor(sourcePath: string, statePath: string, agent = 'agent-1') {
    if (!existsSync(sourcePath)) throw new Error('inbox_source_missing')
    mkdirSync(dirname(statePath), { recursive: true })
    this.db = new Database(statePath, { create: true })
    this.db.exec('PRAGMA busy_timeout = 3000; PRAGMA journal_mode = WAL')
    this.db.exec(`CREATE TABLE IF NOT EXISTS portal_inbox_state (
      recipient TEXT NOT NULL, env_id TEXT NOT NULL,
      is_read INTEGER NOT NULL DEFAULT 0, archived INTEGER NOT NULL DEFAULT 0,
      updated_at TEXT NOT NULL, PRIMARY KEY(recipient, env_id)
    )`)
    this.db.prepare('ATTACH DATABASE ? AS inbox').run(sourcePath)
    this.agent = agent
  }

  close(): void { this.db.close() }

  health(): boolean {
    return !!this.db.query("SELECT 1 AS ok FROM inbox.sqlite_master WHERE name = 'a2a_inbox_message'").get()
  }

  counts(): { total: number; unread: number } {
    const row = this.db.prepare(`SELECT COUNT(*) AS total,
      SUM(CASE WHEN COALESCE(s.is_read, 0) = 0 THEN 1 ELSE 0 END) AS unread
      FROM inbox.a2a_inbox_message m LEFT JOIN portal_inbox_state s
      ON s.recipient = m.recipient AND s.env_id = m.env_id
      WHERE m.recipient = ?`).get(this.agent) as { total: number; unread: number | null }
    return { total: row.total, unread: row.unread ?? 0 }
  }

  list(filters: InboxFilters): { messages: InboxMessage[]; next_cursor: string | null } {
    if (filters.attention) return { messages: [], next_cursor: null }
    const where = ['m.recipient = ?']
    const args: Array<string | number> = [this.agent]
    if (filters.unread) where.push('COALESCE(s.is_read, 0) = 0')
    if (filters.archived !== undefined) {
      where.push('COALESCE(s.archived, 0) = ?')
      args.push(filters.archived ? 1 : 0)
    }
    if (filters.thread) { where.push('m.thread = ?'); args.push(filters.thread) }
    if (filters.search) { where.push('m.body LIKE ?'); args.push(`%${filters.search.replace(/[\\%_]/g, '\\$&')}%`) }
    const cursor = decodeCursor(filters.cursor)
    if (cursor) {
      where.push('(m.delivered_at < ? OR (m.delivered_at = ? AND m.env_id < ?))')
      args.push(cursor[0], cursor[0], cursor[1])
    }
    const limit = Math.min(Math.max(Math.trunc(filters.limit || 50), 1), 200)
    const rows = this.db.prepare(`SELECT m.env_id, m.recipient, m.from_agent AS sender,
      m.msg_type AS type, m.thread, m.corr, m.ts, m.delivered_at AS ingest_ts,
      m.body, m.body_schema, COALESCE(s.is_read, 0) AS read,
      COALESCE(s.archived, 0) AS archived, NULL AS attention_item_id
      FROM inbox.a2a_inbox_message m LEFT JOIN portal_inbox_state s
      ON s.recipient = m.recipient AND s.env_id = m.env_id
      WHERE ${where.join(' AND ')}
      ORDER BY m.delivered_at DESC, m.env_id DESC LIMIT ?`).all(...args, limit + 1) as InboxMessage[]
    const page = rows.slice(0, limit)
    return { messages: page, next_cursor: rows.length > limit ? cursorOf(page[page.length - 1]) : null }
  }

  mark(envId: string, action: 'read' | 'archive'): boolean {
    const exists = this.db.prepare('SELECT 1 FROM inbox.a2a_inbox_message WHERE recipient = ? AND env_id = ?').get(this.agent, envId)
    if (!exists) return false
    const column = action === 'read' ? 'is_read' : 'archived'
    this.db.prepare(`INSERT INTO portal_inbox_state(recipient, env_id, ${column}, updated_at)
      VALUES (?, ?, 1, ?)
      ON CONFLICT(recipient, env_id) DO UPDATE SET ${column} = 1, updated_at = excluded.updated_at`)
      .run(this.agent, envId, new Date().toISOString())
    return true
  }
}

function validToken(received: string, expected: string): boolean {
  const left = Buffer.from(received)
  const right = Buffer.from(expected)
  return left.length === right.length && timingSafeEqual(left, right)
}

export function createPortalInboxHandler(store: PortalInboxStore, token: string): (req: Request) => Response {
  if (!token) throw new Error('inbox_token_required')
  return (req: Request): Response => {
    const url = new URL(req.url)
    if (url.pathname === '/healthz') return json({ ok: store.health() }, store.health() ? 200 : 503)
    if (!validToken(req.headers.get('authorization')?.replace(/^Bearer\s+/i, '') ?? '', token)) return json({ ok: false, error: 'unauthorized' }, 401)
    if (req.headers.get('x-a2a-actor') !== store.agent) return json({ ok: false, error: 'forbidden' }, 403)
    const prefix = `/api/inbox/${store.agent}`
    if (req.method === 'GET' && url.pathname === prefix) {
      const limit = Number(url.searchParams.get('limit') ?? 50)
      return json({ ok: true, ...store.list({
        limit, cursor: url.searchParams.get('cursor') ?? undefined,
        unread: url.searchParams.get('unread') === '1',
        archived: url.searchParams.get('archived') === null ? undefined : url.searchParams.get('archived') === '1',
        attention: url.searchParams.get('attention') === '1',
        thread: url.searchParams.get('thread') ?? undefined,
        search: url.searchParams.get('q') ?? url.searchParams.get('search') ?? undefined,
      }) })
    }
    if (req.method === 'GET' && url.pathname === `${prefix}/counts`) return json({ ok: true, counts: store.counts() })
    if (req.method === 'GET' && url.pathname === `${prefix}/attention/open`) return json({ ok: true, attention: [] })
    const thread = url.pathname.match(new RegExp(`^${prefix}/thread/(.+)$`))
    if (req.method === 'GET' && thread) return json({ ok: true, ...store.list({ limit: Number(url.searchParams.get('limit') ?? 200), thread: decodeURIComponent(thread[1]) }) })
    const action = url.pathname.match(new RegExp(`^${prefix}/message/([^/]+)/(read|archive)$`))
    if (req.method === 'POST' && action) return store.mark(decodeURIComponent(action[1]), action[2] as 'read' | 'archive')
      ? json({ ok: true, changed: 1 }) : json({ ok: false, error: 'not_found' }, 404)
    return json({ ok: false, error: 'not_found' }, 404)
  }
}

if (import.meta.main) {
  const source = process.env.PORTAL_INBOX_SOURCE_DB
  const state = process.env.PORTAL_INBOX_STATE_DB
  const token = process.env.PORTAL_INBOX_API_TOKEN
    ?? (process.env.PORTAL_INBOX_API_TOKEN_FILE ? readFileSync(process.env.PORTAL_INBOX_API_TOKEN_FILE, 'utf8').trim() : '')
  if (!source || !state || !token) throw new Error('portal_inbox_config_missing')
  const store = new PortalInboxStore(source, state, process.env.PORTAL_INBOX_AGENT ?? 'agent-1')
  const server = Bun.serve({
    hostname: process.env.PORTAL_INBOX_BIND ?? '127.0.0.1',
    port: Number(process.env.PORTAL_INBOX_PORT ?? 8913),
    fetch: createPortalInboxHandler(store, token),
  })
  console.error(`[portal-inbox-api] listening on ${server.hostname}:${server.port}`)
}
