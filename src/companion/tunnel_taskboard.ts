import { readTunnelSecretFile } from './tunnel_secret_file.ts'
import { newestTaskboardEpicFirst, sanitizeTaskboardText, taskboardInventoryPages } from '../taskboard/taskboard_tools.ts'
import type { TunnelPolicy, TunnelToolName } from './tunnel_policy.ts'

type ScopeIssuer = { callTool(name: string, args: Record<string, unknown>): Promise<unknown> }
type Row = Record<string, unknown>
function object(value: unknown): value is Row { return !!value && typeof value === 'object' && !Array.isArray(value) }

/** Live-configured read adapter. Every returned task and epic proves its own ancestry. */
export class TunnelTaskboardReader {
  constructor(private readonly issuer: ScopeIssuer, private readonly fetcher: typeof fetch = fetch) {}

  async call(name: TunnelToolName, args: Row, policy: TunnelPolicy, signal: AbortSignal): Promise<Row> {
    const config = policy.taskboard
    if (!config) throw new Error('tunnel_resource_denied')
    const token = await readTunnelSecretFile(config.access_file)
    if (!token || /[\r\n]/.test(token)) throw new Error('tunnel_downstream_error')
    let requests = 0
    const get = async (path: string, scope: string): Promise<unknown> => {
      if (++requests > config.max_requests || signal.aborted) throw new Error('tunnel_request_budget')
      const lease: any = await this.issuer.callTool('a2a_issue_scoped_token', { requested_scope: scope, ttl_sec: config.lease_ttl_sec })
      let authorization: any
      try { authorization = JSON.parse(lease.content[0].text) } catch { throw new Error('tunnel_issuer_denied') }
      if (authorization.ok !== true || authorization.scope !== scope) throw new Error('tunnel_issuer_denied')
      // API path shapes are Taskboard protocol invariants; origin, credentials and
      // request/byte/deadline budgets come exclusively from the current projection.
      const response = await this.fetcher(`${config.origin}${path}`, {
        headers: { authorization: `Bearer ${token}` }, signal, redirect: 'error',
      })
      if (!response.ok || !response.body) throw new Error('tunnel_downstream_error')
      const reader = response.body.getReader()
      const chunks: Uint8Array[] = []
      let bytes = 0
      try {
        for (;;) {
          const chunk = await reader.read()
          if (chunk.done) break
          bytes += chunk.value.length
          if (bytes > policy.limits.max_result_bytes) throw new Error('tunnel_result_too_large')
          chunks.push(chunk.value)
        }
      } finally { await reader.cancel().catch(() => {}); reader.releaseLock() }
      try { return JSON.parse(Buffer.concat(chunks).toString('utf8')) } catch { throw new Error('tunnel_downstream_contract') }
    }
    const rows = (value: unknown, key: string): Row[] => {
      const list = Array.isArray(value) ? value : object(value) ? value[key] : undefined
      if (!Array.isArray(list) || !list.every(object)) throw new Error('tunnel_downstream_contract')
      if (list.length > policy.limits.max_list_items) throw new Error('tunnel_result_too_large')
      return list
    }
    const requireEpic = async (id: number, project: number): Promise<Row> => {
      if (!config.epic_ids.includes(id) || !config.project_ids.includes(project)) throw new Error('tunnel_resource_denied')
      const raw = await get(`/api/epics/${id}`, `taskboard:project:${project}:read`)
      const epic = object(raw) && object(raw.epic) ? raw.epic : raw
      if (!object(epic) || epic.id !== id || !config.project_ids.includes(Number(epic.project_id))
        || epic.project_id !== project) throw new Error('tunnel_resource_denied')
      return epic
    }
    const requireTask = async (id: number): Promise<Row> => {
      if (!config.task_ids.includes(id)) throw new Error('tunnel_resource_denied')
      const task = await get(`/api/tasks/${id}`, `taskboard:task:${id}:read`)
      if (!object(task) || task.id !== id || !config.project_ids.includes(Number(task.project_id))
        || !config.epic_ids.includes(Number(task.epic_id))) throw new Error('tunnel_resource_denied')
      await requireEpic(Number(task.epic_id), Number(task.project_id))
      return task
    }
    const exportRow = (row: Row): Row => {
      const out: Row = {}
      for (const field of config.export_fields) {
        const value = row[field]
        if (typeof value === 'string') out[field] = sanitizeTaskboardText(value, policy.limits.max_text_chars)
        else if (typeof value === 'number' && Number.isSafeInteger(value)) out[field] = value
      }
      return out
    }
    switch (name) {
      case 'a2a_taskboard_get_task': return { ok: true, task: exportRow(await requireTask(Number(args.task_id))) }
      case 'a2a_taskboard_get_task_dependencies': {
        const taskId = Number(args.task_id)
        await requireTask(taskId)
        const dependencies = rows(await get(`/api/tasks/${taskId}/dependencies?limit=${args.limit}`, `taskboard:task:${taskId}:dependencies:read`), 'dependencies')
        const exported: Row[] = []
        for (const dependency of dependencies) {
          if (dependency.task_id !== taskId || !Number.isSafeInteger(dependency.depends_on_id)) throw new Error('tunnel_resource_denied')
          await requireTask(Number(dependency.depends_on_id))
          exported.push({ task_id: taskId, depends_on_id: dependency.depends_on_id })
        }
        return { ok: true, dependencies: exported }
      }
      case 'a2a_taskboard_recent_epics': {
        const project = Number(args.project_id)
        if (!config.project_ids.includes(project)) throw new Error('tunnel_resource_denied')
        const allowed = new Set(config.epic_ids)
        const candidates: Row[] = []
        const pages = taskboardInventoryPages({ field: 'epics', projectId: project }, policy.limits.max_list_items,
          params => get('/api/epics?' + new URLSearchParams(params), `taskboard:project:${project}:read`),
          raw => rows(raw, 'epics'))
        for await (const { rows: epics, versioned } of pages) {
          for (const epic of epics) {
            if (epic.project_id !== project) throw new Error('tunnel_resource_denied')
            if (allowed.has(Number(epic.id))) candidates.push(epic)
          }
          if (versioned) {
            candidates.sort(newestTaskboardEpicFirst)
            candidates.splice(Number(args.limit))
          }
        }
        const exported: Row[] = []
        for (const epic of candidates) {
          exported.push(exportRow(await requireEpic(Number(epic.id), project)))
        }
        return { ok: true, epics: exported.slice(0, Number(args.limit)) }
      }
      case 'a2a_taskboard_epic_tasks': {
        const project = Number(args.project_id)
        const epic = Number(args.epic_id)
        await requireEpic(epic, project)
        const tasks = rows(await get(`/api/tasks?epic_id=${epic}&limit=${args.limit}`, `taskboard:project:${project}:read`), 'tasks')
        const exported: Row[] = []
        for (const task of tasks) {
          if (task.epic_id !== epic || task.project_id !== project || !config.task_ids.includes(Number(task.id))) throw new Error('tunnel_resource_denied')
          exported.push(exportRow(await requireTask(Number(task.id))))
        }
        return { ok: true, tasks: exported.slice(0, Number(args.limit)) }
      }
      default: throw new Error('tunnel_tool_denied')
    }
  }
}
