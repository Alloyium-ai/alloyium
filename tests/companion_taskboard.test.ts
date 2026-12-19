import { afterEach, expect, test } from 'bun:test'
import { mkdtemp, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { TunnelTaskboardReader } from '../src/companion/tunnel_taskboard.ts'
import type { TunnelPolicy } from '../src/companion/tunnel_policy.ts'
import { TaskboardTools } from '../src/taskboard/taskboard_tools.ts'

const original = globalThis.fetch
afterEach(() => { globalThis.fetch = original })

const revision = 'a'.repeat(32)
const project = 4_000_000_000
const now = Date.parse('2026-12-19T00:00:00Z')
const epics = Array.from({ length: 103 }, (_, n) => ({
  id: project + n, project_id: project, title: 'Epic ' + n, status: n === 102 ? 'Done' : 'Open',
  created_at: new Date(now - (103 - n) * 3_600_000).toISOString(),
}))
const issuer = {
  async callTool(_name: string, args: Record<string, unknown>) {
    return { content: [{ text: JSON.stringify({ ok: true, scope: args.requested_scope }) }] }
  },
}
function client(maxRequests = 10, pageSize = 100) {
  return new TaskboardTools({
    access: issuer as any, taskboardUrl: 'https://board.invalid', apiToken: 'test-only', timeoutMs: 5000, nowMs: () => now,
    gitAllowedOrigins: ['https://forge.invalid'],
    epicReadLimits: { pageSize, maxRequests, maxBytes: 500_000, maxCrawls: 1, deadlineMs: 6000 },
  })
}
function mock(get: (url: URL) => unknown) {
  globalThis.fetch = (async (url: string | URL | Request) => Response.json(get(new URL(String(url))))) as typeof fetch
}
function inventory(url: URL) {
  const limit = Number(url.searchParams.get('limit') ?? 100)
  const offset = Number(url.searchParams.get('offset'))
  expect(url.searchParams.get('project_id')).toBe(String(project))
  expect(url.searchParams.get('revision')).toBe(url.searchParams.has('offset') ? revision : null)
  return {
    inventory_version: 1, revision, limit, offset, total: epics.length,
    has_more: offset + limit < epics.length, epics: epics.slice(offset, offset + limit),
  }
}
async function recent(args: Record<string, unknown> = {}, maxRequests = 10) {
  const result = await client(maxRequests).callTool('a2a_taskboard_recent_epics', {
    project_id: project, created_since: '2026-01-01T00:00:00Z', ...args,
  })
  return JSON.parse(result.content[0].text)
}

test('MCP reads the entire scoped inventory before filtering and slicing, including older completed epics', async () => {
  mock(inventory)
  const newest = await recent({ limit: 1 })
  expect(newest).toMatchObject({ ok: true, total: 103, offset: 0, has_more: true })
  expect(newest.epics[0]).toMatchObject({ id: project + 102, status: 'Done' })
  const oldest = await recent({ offset: 100, limit: 10 })
  expect(oldest.has_more).toBe(false)
  expect(oldest.epics.map((e: any) => e.id)).toEqual([project + 2, project + 1, project])
  expect((await recent({}, 1)).error).toBe('epic_read_request_budget_exceeded')
})

test('MCP reports continuation for versioned projects and retains preexisting IDs in epic task queries', async () => {
  mock(url => {
    if (url.pathname === '/api/projects') {
      expect(url.searchParams.get('offset')).toBe('100')
      return { inventory_version: 1, revision, total: 101, offset: 100, limit: 10, has_more: false,
        projects: [{ id: project, name: 'Existing', git_url: 'omitted' }] }
    }
    if (url.pathname === '/api/epics/' + project) return epics[0]
    expect(url.pathname).toBe('/api/tasks')
    expect(url.searchParams.get('epic_id')).toBe(String(project))
    return { limit: 100, offset: 0, total: 1, tasks: [{ id: 40, project_id: project, epic_id: project, title: 'Task' }] }
  })
  const tools = client()
  const result = await tools.callTool('a2a_taskboard_list_projects', { offset: 100, limit: 10 })
  const page = JSON.parse(result.content[0].text)
  expect(page).toMatchObject({ ok: true, total: 101, has_more: false })
  expect(page.projects).toEqual([{ id: project, project_id: project, name: 'Existing' }])
  const tasks = await tools.callTool('a2a_taskboard_epic_tasks', { project_id: project, epic_id: project })
  expect(JSON.parse(tasks.content[0].text)).toMatchObject({ ok: true, tasks: [{ id: 40, epic_id: project }] })
})

test('MCP refuses mixed revisions, duplicate and foreign epics, early truncation and downgrade mid-read', async () => {
  for (const change of [
    { revision: 'b'.repeat(32) }, { epics: epics.slice(0, 3) },
    { epics: epics.slice(-3).map(e => ({ ...e, project_id: 2 })) },
    { total: 104 }, { inventory_version: undefined }, { truncated: true },
  ]) {
    mock(url => {
      const page = inventory(url)
      return page.offset ? { ...page, ...change } : page
    })
    const result = await recent()
    expect(result.ok).toBe(false)
    expect(result.epics).toBeUndefined()
  }
})

test('legacy boards still return all epics without implicit pagination and incomplete envelopes fail closed', async () => {
  mock(url => {
    expect(url.search).toBe('?project_id=' + project)
    return epics
  })
  expect((await recent()).total).toBe(103)
  for (const metadata of [{ has_more: true }, { total: 103 }, { partial: true }, { truncated: true }, { revision }]) {
    mock(() => ({ epics: epics.slice(0, 100), ...metadata }))
    expect((await recent()).ok).toBe(false)
  }
})

test('legacy single-array responses still support request-scoped epics', async () => {
  mock(() => [{ id: 7, title: 'Legacy', created_at: epics[0].created_at }])
  expect(await recent()).toMatchObject({ ok: true, epic_project_scope: 'request', epics: [{ id: 7 }] })
})

test('Companion pages within scope and verifies only the latest allowed epic before export', async () => {
  const dir = await mkdtemp(join(tmpdir(), 'taskboard-reader-'))
  try {
    const file = join(dir, 'access')
    await writeFile(file, 'fixture', { mode: 0o600 })
    const policy = {
      taskboard: { access_file: file, origin: 'https://board.invalid', max_requests: 5, lease_ttl_sec: 60,
        project_ids: [project], epic_ids: [project, project + 101], export_fields: ['id', 'title'] },
      limits: { max_result_bytes: 500_000, max_list_items: 50, max_text_chars: 256 },
    } as TunnelPolicy
    const paths: string[] = []
    const reader = new TunnelTaskboardReader(issuer, (async (value: URL | string | Request) => {
      const url = new URL(String(value))
      paths.push(url.pathname)
      if (url.pathname === '/api/epics') {
        const page = inventory(url)
        // 06:30 UTC must sort after 06:00 UTC regardless of the host timezone.
        page.epics = page.epics.map(e => ({ ...e, created_at: e.id === project + 101
          ? '2026-03-08T06:30:00' : '2026-03-08T01:00:00-05:00' }))
        return Response.json(page)
      }
      return Response.json({ ...epics[101], title: 'Verified' })
    }) as typeof fetch)
    const result = await reader.call('a2a_taskboard_recent_epics', { project_id: project, limit: 1 }, policy, new AbortController().signal)
    expect(paths).toEqual(['/api/epics', '/api/epics', '/api/epics', '/api/epics', '/api/epics/' + (project + 101)])
    expect(result).toEqual({ ok: true, epics: [{ id: project + 101, title: 'Verified' }] })
  } finally {
    await rm(dir, { recursive: true, force: true })
  }
})

test('MCP creates projects only after a complete bounded duplicate check', async () => {
  const args = { name: 'Demo', git_url: 'https://forge.invalid/org/demo.git' }
  const existing = Array.from({ length: 103 }, (_, i) => ({ id: project + i, name: 'Project ' + i }))
  let writes = 0
  const check = async (second: Record<string, unknown>, maxRequests = 10) => {
    globalThis.fetch = (async (url: string | URL | Request, init?: RequestInit) => {
      if (init?.method === 'POST') {
        writes++
        return Response.json({ id: project + 200, ...args })
      }
      const params = new URL(String(url)).searchParams
      const offset = Number(params.get('offset'))
      expect(params.get('revision')).toBe(offset ? revision : null)
      return Response.json({ inventory_version: 1, revision, limit: 100, offset, total: 103, has_more: !offset,
        projects: existing.slice(offset, offset + 100), ...(offset ? second : {}) })
    }) as typeof fetch
    const result = await client(maxRequests).callTool('a2a_taskboard_create_project', args)
    return JSON.parse(result.content[0].text)
  }
  const duplicate = [...existing.slice(100, 102), { id: project + 102, name: 'demo' }]
  expect((await check({ projects: duplicate })).error).toBe('duplicate_project_name')
  expect((await check({ revision: 'c'.repeat(32) })).error).toBe('inventory_page_inconsistent')
  expect((await check({ projects: existing.slice(0, 3) })).error).toBe('inventory_page_inconsistent')
  expect((await check({}, 1)).error).toBe('epic_read_request_budget_exceeded')
  expect(writes).toBe(0)
  expect((await check({})).ok).toBe(true)
  expect(writes).toBe(1)
})

test('MCP never treats an invalid or incomplete legacy project response as an empty list', async () => {
  const args = { name: 'Demo', git_url: 'https://forge.invalid/org/demo.git' }
  for (const response of [{}, { projects: [{}] }, { projects: [], has_more: true }, { items: [], revision }]) {
    let requests = 0
    mock(() => { requests++; return response })
    const result = await client().callTool('a2a_taskboard_create_project', args)
    expect(JSON.parse(result.content[0].text).ok).toBe(false)
    expect(requests).toBe(1)
  }
})

test('MCP respects the public task page ceiling with larger local read policies', async () => {
  mock(url => {
    if (url.pathname === '/api/epics/' + project) return epics[0]
    expect(url.searchParams.get('limit')).toBe('1000')
    return { limit: 1000, offset: 0, total: 0, tasks: [] }
  })
  const result = await client(10, 5000).callTool('a2a_taskboard_epic_tasks', { project_id: project, epic_id: project })
  expect(JSON.parse(result.content[0].text)).toMatchObject({ ok: true, tasks: [] })
})
