import { createHash } from 'node:crypto'
import { isValidCwdRef } from '../codex/codex_build_authz.ts'
import type { PortalMessage } from './a2a_portal_messages.ts'
import type { PortalSendOutboxStore, PortalSendOutboxPayload, PortalSendOutboxRow } from './portal_send_outbox.ts'

export const PORTAL_LAUNCH_REQUEST = 'a2a.launch.request.v1'
const RESULT_SCHEMA = 'a2a.launch.result.v1'
const AGENT_ID = /^[a-z0-9-]{1,64}$/
const REQUEST_ID = /^[a-f0-9]{32}$/

export type PortalLaunch = {
  operatorId: string
  parent: string
  child: string
  title: string
  task: string
}

export function portalLaunchParents(value = ''): Set<string> {
  return new Set(value.split(',').map(v => v.trim()).filter(v => AGENT_ID.test(v)))
}

// Both the workspace and the Forgejo origin are operator-supplied. No browser
// request can select a repository, change the origin or introduce credentials.
export function portalLaunchWorkspace(value = '', forge = ''): { spec: string; label: string } | null {
  const spec = value.trim()
  const trusted = forge.trim().replace(/\/$/, '')
  if (!trusted.startsWith('https://') || !spec.startsWith(trusted + '/')) return null
  try {
    if (new URL(trusted).origin !== trusted) return null
  } catch { return null }
  const path = spec.slice(trusted.length + 1)
  const parsed = /^[a-z0-9_-][a-z0-9_.-]*\/([a-z0-9_-][a-z0-9_.-]*)\.git@(release-[a-z0-9._-]+)$/.exec(path)
  if (!parsed || path.includes('..') || path.endsWith('.') || path.endsWith('.lock')) return null
  return { spec, label: `${parsed[1]} · ${parsed[2]}` }
}

export function isPortalLaunchRequest(body: string): boolean {
  try { return JSON.parse(body)?.schema === PORTAL_LAUNCH_REQUEST } catch { return false }
}

export async function readPortalLaunchInput(req: Request): Promise<unknown> {
  const reader = req.body?.getReader()
  if (!reader) return null
  const chunks: Uint8Array[] = []
  let size = 0
  try {
    for (;;) {
      const part = await reader.read()
      if (part.done) break
      size += part.value.byteLength
      if (size > 8192) { await reader.cancel(); return null }
      chunks.push(part.value)
    }
    return JSON.parse(Buffer.concat(chunks).toString())
  } catch { return null }
}

function makePayload(id: string, thread: string, target: string, body: object, created: string): PortalSendOutboxPayload {
  return {
    schema: 'portal.send.outbox.v1', send_id: id, args: { to: target, type: 'request', thread, body: JSON.stringify(body) },
    send_mode: 'one-off', chat_context: null, thread_key: thread, cwd: null, routed_to: target,
    reply_tracking: false, queued_at: created,
  }
}

export function queuePortalChildLaunch(store: PortalSendOutboxStore, operatorId: string, parents: Set<string>, input: unknown, worktree: string) {
  const body = input as Record<string, unknown> | null
  if (!body || typeof body !== 'object' || Array.isArray(body)) return { ok: false, error: 'invalid_launch' } as const
  const { parent, request_id: requestId } = body
  const task = typeof body.task === 'string' ? body.task.trim() : ''
  const title = (typeof body.title === 'string' && body.title.trim() || task.split(/\r?\n/)[0]).replace(/\s+/g, ' ').slice(0, 60)
  if (typeof parent !== 'string' || !AGENT_ID.test(parent)) return { ok: false, error: 'parent_unavailable' } as const
  if (typeof requestId !== 'string' || !REQUEST_ID.test(requestId) || !task || Buffer.byteLength(task) > 4096) {
    return { ok: false, error: 'invalid_launch' } as const
  }
  const hash = createHash('sha256').update(JSON.stringify([operatorId, requestId])).digest('hex')
  const id = `portal-launch-${hash.slice(0, 32)}`
  const child = `${parent.slice(0, 37)}-sub-${hash.slice(0, 20)}`
  const launch: PortalLaunch = { operatorId, parent, child, title, task }
  return store.db.transaction(() => {
    const existing = store.read(id)
    if (existing) {
      const prior = existing.payload.launch
      if (!prior || prior.operatorId !== operatorId || prior.parent !== parent || prior.task !== task || prior.title !== title) {
        return { ok: false, error: 'launch_request_conflict' } as const
      }
      return { ok: true, operation: launchStatus(store, existing) } as const
    }
    if (!parents.has(parent)) return { ok: false, error: 'parent_unavailable' } as const
    const payload = makePayload(id, id, parent, { schema: PORTAL_LAUNCH_REQUEST, job_id: id, agent_id: child, label: title, worktree }, new Date().toISOString())
    return { ok: true, operation: launchStatus(store, store.enqueue({ ...payload, launch })) } as const
  }).immediate()
}

export function readPortalChildLaunch(store: PortalSendOutboxStore, operatorId: string, id: string) {
  const row = store.read(id)
  return row?.payload.launch?.operatorId === operatorId ? launchStatus(store, row) : null
}

function launchStatus(store: PortalSendOutboxStore, row: PortalSendOutboxRow) {
  const launch = row.payload.launch!
  const task = store.read(`${row.id}-task`)
  const state = row.reply_status === 'failed' ? 'launch_rejected'
    : task?.status === 'published' ? 'task_sent'
    : task?.status === 'failed' ? 'task_delivery_failed'
    : task ? 'assigning_task'
    : row.status === 'failed' ? 'check_launch_status'
    : row.status === 'published' ? 'waiting_for_child'
    : 'launch_queued'
  return { id: row.id, parent: launch.parent, title: launch.title, child: task ? launch.child : null, thread: row.id, state }
}

// Call only with messages supplied by the receiver's verified direct callback.
export function acceptPortalLaunchResult(store: PortalSendOutboxStore, message: PortalMessage, portalId: string): boolean {
  if (message.type !== 'reply' || message.to !== portalId || !message.corr) return false
  let body: any
  try { body = JSON.parse(message.body) } catch { return false }
  if (body?.schema !== RESULT_SCHEMA || typeof body.job_id !== 'string' || body.dry_run === true) return false
  return store.db.transaction(() => {
    const row = store.findPublishedByBusId(message.corr!)
    const launch = row?.payload.launch
    if (!row || !launch || row.reply_id || row.id !== body.job_id || launch.parent !== message.from || launch.child !== body.agent_id) return false
    if (body.status === 'launched' && body.parent_agent_id !== launch.parent) return false
    if (body.status !== 'launched' && body.status !== 'failed') return false
    const outcome = body.status === 'launched' ? 'reply' : 'failed'
    if (!store.stageTerminalReply(row.id, message.id, outcome, message.t)) return false
    if (outcome === 'reply') {
      const id = `${row.id}-task`
      const outgoing = makePayload(id, row.id, launch.child, {
        schema: 'codex.job.request.v1', job_id: id, thread_key: row.id, reply_to: portalId,
        input: [{ type: 'text', text: launch.task }], sandbox: 'read-only',
        ...(isValidCwdRef(body.cwd_ref) ? { cwd_ref: body.cwd_ref } : {}),
      }, new Date().toISOString())
      store.enqueue(outgoing)
    }
    if (!store.recordTerminalReply(row.id, message.id, outcome)) throw new Error('portal_launch_receipt_commit_failed')
    return true
  }).immediate()
}
