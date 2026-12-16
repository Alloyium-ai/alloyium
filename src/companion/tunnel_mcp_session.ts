import { Server } from '@modelcontextprotocol/server'
import type { Transport } from '@modelcontextprotocol/server'
import { serveStdio, type StdioServerHandle } from '@modelcontextprotocol/server/stdio'
import { TunnelGuard, type TunnelWorkObserver } from './tunnel_guard.ts'
import { z } from 'zod'
import type { CompanionEvents } from './companion_events.ts'
import type { JobToolHandlers } from '../transport/mcp_session.ts'
import { eventSubscribeSchema, eventUnsubscribeSchema, type EventMutationControl } from './companion_events_policy.ts'

function workObserver(server: Server, context: any): TunnelWorkObserver {
  const requestId = context.mcpReq.id
  return async state => { await server.notification({
    method: 'notifications/alloyium/tunnel/work', params: { requestId, state },
  }) }
}

/** Cancellation suppresses the SDK response, so the shim needs a separate settlement marker. */
async function cancellable<T>(server: Server, context: any, run: (signal: AbortSignal) => Promise<T>): Promise<T> {
  const signal = context.mcpReq.signal as AbortSignal
  try { return await run(signal) }
  finally {
    if (signal.aborted) await server.notification({ method: 'notifications/alloyium/tunnel/work',
      params: { requestId: context.mcpReq.id, state: 'cancelled' } }).catch(() => {})
  }
}

/** MCP option A exposes only the authoritative tunnel catalog, with no channel/prompt instructions. */
export type TunnelMcpSession = Pick<Server, 'connect' | 'close' | 'notification'> & { readonly server: Server }

export async function buildTunnelMcpServer(guard: TunnelGuard, events?: CompanionEvents, jobTools?: JobToolHandlers): Promise<TunnelMcpSession> {
  let catalog = await guard.catalog()
  // Server and method names are wire identifiers, not operational settings.
  const server = new Server({ name: 'alloyium-tunnel', version: guard.enrollment.schema }, {
    capabilities: { tools: { listChanged: true }, resources: { listChanged: true }, ...(events ? { events: {} } : {}) } as any, instructions: '',
  })
  let closed = false
  let initialized = false
  let timer: ReturnType<typeof setTimeout> | undefined
  const refresh = async (): Promise<void> => {
    if (closed) return
    try {
      const next = await guard.catalog()
      if (next.fingerprint !== catalog.fingerprint && initialized) {
        await server.notification({ method: 'notifications/tools/list_changed' })
        await server.notification({ method: 'notifications/resources/list_changed' })
      }
      catalog = next
    } catch {
      // A failed projection invalidates an already advertised catalog too. Retain
      // only its last verified polling cadence, never any authorization grant.
      if ((catalog.tools.length || catalog.resources.length) && initialized) {
        await server.notification({ method: 'notifications/tools/list_changed' }).catch(() => {})
        await server.notification({ method: 'notifications/resources/list_changed' }).catch(() => {})
      }
      catalog = { ...catalog, tools: [], resources: [], fingerprint: '' }
    } finally {
      if (!closed) {
        timer = setTimeout(() => { void refresh() }, catalog.pollMs)
        timer.unref?.()
      }
    }
  }
  server.oninitialized = () => { initialized = true; void refresh() }
  server.onclose = () => { closed = true; if (timer) clearTimeout(timer) }
  server.setRequestHandler('tools/list', async () => {
    const profiled = await jobTools?.list()
    if (profiled) return { tools: profiled }
    const current = await guard.catalog()
    return { tools: current.tools as any[] }
  })
  server.setRequestHandler('tools/call', async (request, context) =>
    cancellable(server, context, async signal => {
      const { name, arguments: args = {} } = request.params
      return await jobTools?.call(name, args) ?? guard.call(name, args, undefined, workObserver(server, context), signal)
    }))
  server.setRequestHandler('resources/list', async () => ({ resources: (await guard.catalog()).resources as any[] }))
  server.setRequestHandler('resources/templates/list', async () => ({ resourceTemplates: [] }))
  server.setRequestHandler('resources/read', async (request, context) =>
    cancellable(server, context, signal => guard.readResource(request.params.uri, workObserver(server, context), signal)))
  // The SDK advertises protocol support. events/list checks the current signed event grant.
  if (events) {
    if (events.owner !== guard.session.peerId) throw new Error('tunnel_identity_mismatch')
    const register = (method: string, schema: z.ZodType, run: (params: unknown, control: EventMutationControl) => Promise<unknown>) => {
      server.setRequestHandler(method, { params: schema, result: z.unknown() }, async (params: unknown, context: any) =>
        cancellable(server, context, signal => guard.eventOperation(method, params,
          control => run(params, control), workObserver(server, context), signal)))
    }
    register('events/list', z.strictObject({ cursor: z.string().optional() }), () => events.list())
    register('events/subscribe', eventSubscribeSchema, (params, control) => events.subscribe(params, control))
    register('events/unsubscribe', eventUnsubscribeSchema, (params, control) => events.unsubscribe(params, control))
  }
  // The public SDK entry owns protocol selection. Direct Server.connect stays on the legacy era.
  // Use its supported custom transport binding for the authenticated UDS connection too.
  let handle: StdioServerHandle | undefined
  return { server, async connect(transport: Transport) {
    if (handle) throw new Error('tunnel_session_exists')
    handle = serveStdio(() => server, { transport })
  }, async close() { if (handle) await handle.close(); else await server.close() },
    notification: (message, options) => server.notification(message, options) }
}
