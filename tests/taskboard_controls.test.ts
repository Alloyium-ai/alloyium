import { afterEach, describe, expect, test } from 'bun:test'
import { TaskboardTools } from '../src/taskboard/taskboard_tools.ts'
import { isAllowedAccessScope, scopeMatchesPolicy } from '../src/access/access_token_issuer.ts'
import { oneshotTaskProfile, oneshotTaskPersonaIssue } from '../src/taskboard/taskboard_oneshot_queue.ts'

const NOW = Date.parse('2026-06-28T22:00:00.000Z')
const originalFetch = globalThis.fetch
afterEach(() => { globalThis.fetch = originalFetch })

function resultBody(res: any): any {
  return JSON.parse(res.content[0].text)
}

function access(ok = true, seen: string[] = []): any {
  return {
    callTool: async (name: string, args: Record<string, any>) => {
      expect(name).toBe('a2a_issue_scoped_token')
      seen.push(args.requested_scope)
      return {
        content: [{
          type: 'text',
          text: JSON.stringify(ok
            ? { ok: true, delivery: 'brokered', token_ref: 'lease:test', scope: args.requested_scope, expires_at: '2026-06-28T22:05:00.000Z' }
            : { ok: false, error: 'scope_denied' }),
        }],
        ...(ok ? {} : { isError: true }),
      }
    },
  }
}

describe('Taskboard controls', () => {
  test('dependency removal requires an exact grant for the named edge', () => {
    const requested = 'taskboard:task:4242:dependency:delete:2424'
    expect(isAllowedAccessScope(requested)).toBe(true)
    expect(isAllowedAccessScope('taskboard:task:4242:dependency:delete')).toBe(false)
    expect(scopeMatchesPolicy(requested, requested)).toBe(true)
    expect(scopeMatchesPolicy(requested, 'taskboard:task:4242:dependency:delete:2425')).toBe(false)
    for (const pattern of ['taskboard:*', 'taskboard:task:*:*', 'taskboard:task:4242:*']) {
      expect(scopeMatchesPolicy(pattern, requested)).toBe(false)
    }
  })

  test('removes only the exact authorized dependency', async () => {
    const scopes: string[] = []
    globalThis.fetch = (async (url: RequestInfo | URL, init?: RequestInit) => {
      const endpoint = new URL(String(url))
      expect(endpoint.pathname).toBe('/api/tasks/4242/dependencies/2424')
      expect(endpoint.searchParams.get('deleted_by')).toBe('agent-a')
      expect(init?.method).toBe('DELETE')
      return Response.json({ status: 'deleted', dependency_id: 2424 })
    }) as typeof fetch
    const tools = new TaskboardTools({ timeoutMs: 5000,
      access: access(true, scopes),
      apiToken: 'server-token',
      taskboardUrl: 'http://taskboard.example',
      agentId: 'agent-a',
      nowMs: () => NOW,
    })
    const result = resultBody(await tools.callTool('a2a_taskboard_remove_task_dependency', {
      task_id: 4242, dependency_id: 2424,
    }))
    expect(scopes).toEqual(['taskboard:task:4242:dependency:delete:2424'])
    expect(result).toMatchObject({ ok: true, task_id: 4242, dependency_id: 2424 })
  })

  test('denied dependency removal never reaches Taskboard', async () => {
    const scopes: string[] = []
    let calls = 0
    globalThis.fetch = (async () => {
      calls++
      return Response.json({ status: 'deleted', dependency_id: 2424 })
    }) as unknown as typeof fetch
    const tools = new TaskboardTools({ timeoutMs: 5000,
      access: access(false, scopes),
      apiToken: 'server-token',
      taskboardUrl: 'http://taskboard.example',
      agentId: 'agent-a',
      nowMs: () => NOW,
    })
    const result = resultBody(await tools.callTool('a2a_taskboard_remove_task_dependency', {
      task_id: 4242, dependency_id: 2424,
    }))
    expect(scopes).toEqual(['taskboard:task:4242:dependency:delete:2424'])
    expect(result).toMatchObject({ ok: false, error: 'taskboard_scope_denied', detail: 'scope_denied' })
    expect(calls).toBe(0)
  })

  test('an unsigned Architect ticket runs the architect profile; a signed profile wins', () => {
    const execution = { backend: 'codex' as const, model: 'm', effort: 'high', endpoint: 'codex', routing_revision: 1, routing_sha256: 'x', routing_source: '{}' }
    expect(oneshotTaskProfile({ agent: 'Architect' }, execution)).toBe('architect')
    expect(oneshotTaskProfile({ agent: 'Architect' })).toBeUndefined()
    expect(oneshotTaskProfile({ agent: 'Architect' }, { ...execution, workflow: { profile: 'developer', scope: 'task:1' } })).toBe('developer')
    expect(oneshotTaskProfile({ agent: 'Developer' }, execution)).toBeUndefined()
    expect(oneshotTaskPersonaIssue({ agent: 'Architect' }, oneshotTaskProfile({ agent: 'Architect' }, execution))).toBeNull()
  })
})
