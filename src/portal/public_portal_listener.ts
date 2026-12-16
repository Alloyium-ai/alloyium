import type { PublicLocalStack } from '../runtime/public_local_stack.ts'

type Listener = NonNullable<PublicLocalStack['targets']['full-codex']['services'][string]['portalListener']>
export type PortalListenerSettings = Omit<Listener, 'refreshMs'> & { refreshMs?: number }

/** True when a revision changes the bound socket or its idle timeout. */
function portalListenerChanged(current: PortalListenerSettings, next: PortalListenerSettings) {
  return next.hostname !== current.hostname || next.port !== current.port
    || next.idleTimeoutSeconds !== current.idleTimeoutSeconds
}

/**
 * Bind the portal from live configuration, draining accepted requests on each revision.
 * `reportBound` runs after every completed bind, when the configured socket accepts
 * connections and a replaced listener no longer does. It is the readiness record.
 */
export async function startPortalListener(
  readSettings: () => Promise<PortalListenerSettings>,
  fetch: (request: Request) => Response | Promise<Response>,
  reportError: (error: unknown) => void,
  reportBound: (settings: PortalListenerSettings) => void = () => {},
) {
  let settings = await readSettings()
  const bind = (value: PortalListenerSettings) => Bun.serve({
    hostname: value.hostname, port: value.port, idleTimeout: value.idleTimeoutSeconds, fetch,
  })
  let server = bind(settings)
  reportBound(settings)
  let closed = false
  let timer: ReturnType<typeof setTimeout> | undefined
  let pending: Promise<void> | undefined
  const rebind = (next: PortalListenerSettings) => {
    const previous = server
    const samePort = next.port === settings.port
    // Wildcard and specific-address listeners cannot coexist on the same port.
    if (samePort) void previous.stop(false)
    try { server = bind(next) }
    catch (error) {
      if (samePort) server = bind(settings)
      throw error
    }
    if (!samePort) void previous.stop(false)
  }
  const refreshOnce = async () => {
    const next = await readSettings()
    if (closed) return
    const changed = portalListenerChanged(settings, next)
    if (changed) rebind(next)
    settings = next
    if (changed) reportBound(next)
  }
  const refresh = (): Promise<void> => {
    if (!pending) pending = refreshOnce().finally(() => { pending = undefined })
    return pending
  }
  const schedule = () => {
    if (closed || settings.refreshMs === undefined) return
    timer = setTimeout(async () => {
      try { await refresh() } catch (error) { reportError(error) }
      schedule()
    }, settings.refreshMs)
    timer.unref?.()
  }
  schedule()
  return {
    refresh,
    get settings() { return settings },
    close: async () => {
      closed = true
      if (timer) clearTimeout(timer)
      await pending?.catch(() => {})
      await server.stop(false)
    },
  }
}
