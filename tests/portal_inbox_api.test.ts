import { expect, test } from 'bun:test'
import { Database } from 'bun:sqlite'
import { mkdtempSync, rmSync } from 'node:fs'
import { join } from 'node:path'
import { PortalInboxStore, createPortalInboxHandler } from '../src/portal/portal_inbox_api.ts'
import { parse } from 'yaml'

test('the inbox runs on loopback inside the unprivileged portal with no published API port', async () => {
  const compose = parse(await Bun.file(new URL('../compose.yaml', import.meta.url)).text(), {merge:true})
  const service = compose.services['a2a-portal']
  expect(service.network_mode).toBeUndefined()
  expect(service.user).toBe('1000:1000')
  expect(service.environment.A2A_PORTAL_INBOX_API_URL).toBe('http://127.0.0.1:8913')
  expect(service.ports).toHaveLength(1)
  expect(service.ports[0]).toMatch(/^127\.0\.0\.1:.*:8900$/)
  expect(service.restart).toBe('unless-stopped')
})

test('the portal inbox reads a live inbox and keeps read state separate', async () => {
  const dir = mkdtempSync(join(process.cwd(), 'tests/.portal-inbox-'))
  try {
    const sourcePath = join(dir, 'source.sqlite3')
    const source = new Database(sourcePath, { create: true })
    source.exec(`CREATE TABLE a2a_inbox_message (
      env_id TEXT, recipient TEXT, from_agent TEXT, msg_type TEXT, thread TEXT,
      corr TEXT, ts TEXT, delivered_at TEXT, body TEXT, body_schema TEXT
    )`)
    source.prepare('INSERT INTO a2a_inbox_message VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)')
      .run('message-1', 'agent-1', 'a2a-portal', 'request', 'thread-1', null,
        '2026-09-23T12:00:00Z', '2026-09-23T12:00:00Z', 'hello', null)
    source.close()

    const store = new PortalInboxStore(sourcePath, join(dir, 'state.sqlite3'))
    const handler = createPortalInboxHandler(store, 'secret')
    const request = (path: string, method = 'GET', token = 'secret', actor = 'agent-1') =>
      new Request(`http://127.0.0.1:8913${path}`, { method, headers: { authorization: `Bearer ${token}`, 'x-a2a-actor': actor } })

    expect(handler(request('/api/inbox/agent-1/counts', 'GET', 'wrong')).status).toBe(401)
    expect(handler(request('/api/inbox/agent-1/counts', 'GET', 'secret', 'agent-2')).status).toBe(403)
    expect(await handler(request('/api/inbox/agent-1/counts')).json()).toEqual({ ok: true, counts: { total: 1, unread: 1 } })
    const listed = await handler(request('/api/inbox/agent-1?archived=0')).json()
    expect(listed.messages).toMatchObject([{ env_id: 'message-1', sender: 'a2a-portal', read: 0 }])
    expect((await handler(request('/api/inbox/agent-1/message/message-1/read', 'POST')).json()).ok).toBe(true)
    expect(await handler(request('/api/inbox/agent-1/counts')).json()).toEqual({ ok: true, counts: { total: 1, unread: 0 } })
    expect((await handler(request('/api/inbox/agent-1?unread=1')).json()).messages).toEqual([])
    expect((await handler(request('/api/inbox/agent-1/message/message-1/archive', 'POST')).json()).ok).toBe(true)
    expect((await handler(request('/api/inbox/agent-1?archived=0')).json()).messages).toEqual([])
    expect((await handler(request('/api/inbox/agent-1?archived=1')).json()).messages).toMatchObject([{ env_id: 'message-1' }])
    expect(await handler(request('/api/inbox/agent-1/attention/open')).json()).toEqual({ ok: true, attention: [] })
    store.close()
  } finally {
    rmSync(dir, { recursive: true, force: true })
  }
})
