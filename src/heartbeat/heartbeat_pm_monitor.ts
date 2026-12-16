import { readFile } from 'node:fs/promises'
import { RedisClient } from 'bun'
import type { LiveHeartbeatPolicy, LiveHeartbeatTarget, PmObservation } from './heartbeat_live.ts'
import type { RuntimeConfigRedis } from '../runtime/runtime_config_projection.ts'

type FetchJson = (url: URL, timeoutMs: number, maxBytes: number, accessFile: string | undefined, signal: AbortSignal) => Promise<unknown>

/** Observe actual PM outbound traffic and queue intake; presence is not progress. */
export class PmTickObserver {
  private observations = new Set<() => void>()

  constructor(private options: {
    connect?: (url: string) => RuntimeConfigRedis & { close(): void }
    fetchJson?: FetchJson
    now?: () => number
  } = {}) {}

  async observe(target: LiveHeartbeatTarget, policy: LiveHeartbeatPolicy, now: number): Promise<PmObservation> {
    const monitor = target.pm_monitor!
    // Each observation owns its connection: a sibling failure must cancel this
    // read without interrupting another target observing the same Redis URL.
    const controller = new AbortController()
    const client = this.options.connect ? this.options.connect(monitor.intake_redis_url)
      : new RedisClient(monitor.intake_redis_url, { connectionTimeout: policy.io_timeout_ms })
    if (client instanceof RedisClient) {
      // Bun can finish a lazy connection after close() was called before its
      // handshake. Close that late connection too; it belongs to this observation.
      client.onconnect = () => { if (controller.signal.aborted) client.close() }
    }
    const cancel = () => {
      if (!this.observations.delete(cancel)) return
      controller.abort()
      client.close()
    }
    this.observations.add(cancel)
    let timer: ReturnType<typeof setTimeout> | undefined
    try {
      const results = await Promise.race([
        Promise.all([this.activity(target, policy, now, controller.signal), this.intake(client, monitor.intake_stream),
          this.waiting(target, policy, controller.signal)]),
        new Promise<never>((_, reject) => {
          timer = setTimeout(() => reject(new Error('pm_observation_timeout')), policy.io_timeout_ms)
        }),
      ])
      return { last_activity_ms: results[0], last_intake_ms: results[1], prs_waiting: results[2] }
    } finally {
      clearTimeout(timer)
      cancel()
    }
  }

  close(): void {
    for (const cancel of this.observations) cancel()
  }

  private async activity(target: LiveHeartbeatTarget, policy: LiveHeartbeatPolicy, now: number, signal: AbortSignal): Promise<number | null> {
    const monitor = target.pm_monitor!
    let cursor: string | null = null
    let latest: number | null = null
    for (let page = 0; page < monitor.activity_max_pages; page++) {
      signal.throwIfAborted()
      const url = new URL(monitor.activity_url)
      url.searchParams.set('agents', target.agent_id)
      url.searchParams.set('types', 'msg,reply')
      url.searchParams.set('from', new Date(now - monitor.missed_after_ms).toISOString())
      url.searchParams.set('order', 'desc')
      url.searchParams.set('limit', String(monitor.activity_page_size))
      if (cursor) url.searchParams.set('cursor', cursor)
      const body = await (this.options.fetchJson ?? fetchJson)(url, policy.io_timeout_ms, policy.response_max_bytes, undefined, signal)
      const completedAt = (this.options.now ?? Date.now)()
      if (!body || typeof body !== 'object' || !('events' in body) || !Array.isArray(body.events)) throw new Error('pm_activity_invalid')
      for (const event of body.events) {
        // Inbound scheduler messages and presence beats cannot mask a stalled PM.
        if (event.from_agent !== target.agent_id || !['msg', 'reply'].includes(event.msg_type)
          || !['verified', 'observed'].includes(event.trust_status)) continue
        const timestamp = Date.parse(event.observed_at)
        if (!Number.isFinite(timestamp) || timestamp > completedAt) throw new Error('pm_activity_timestamp_invalid')
        latest = Math.max(latest ?? 0, timestamp)
      }
      if (!('next_cursor' in body) || !(body.next_cursor === null || typeof body.next_cursor === 'string')) throw new Error('pm_activity_cursor_invalid')
      if (latest !== null || body.next_cursor === null) return latest
      if (!body.next_cursor || body.next_cursor === cursor) throw new Error('pm_activity_cursor_invalid')
      cursor = body.next_cursor
    }
    // An incomplete scan is unknown, not proof of inactivity.
    throw new Error('pm_activity_scan_bound_exceeded')
  }

  private async intake(client: RuntimeConfigRedis, stream: string): Promise<number | null> {
    // One entry suffices for this existence/latest-time query (Redis stream protocol).
    const result = await client.send('XREVRANGE', [stream, '+', '-', 'COUNT', '1'])
    const completedAt = (this.options.now ?? Date.now)()
    if (!Array.isArray(result)) throw new Error('pm_intake_invalid')
    if (!result.length) return null
    const id = result[0]?.[0]
    if (typeof id !== 'string' || !/^\d+-\d+$/.test(id)) throw new Error('pm_intake_id_invalid')
    const timestamp = Number(id.split('-')[0])
    if (!Number.isSafeInteger(timestamp) || timestamp > completedAt) throw new Error('pm_intake_timestamp_invalid')
    return timestamp
  }

  private async waiting(target: LiveHeartbeatTarget, policy: LiveHeartbeatPolicy, signal: AbortSignal): Promise<boolean> {
    const results = await Promise.all(target.pm_monitor!.repositories.map(async repository => {
      signal.throwIfAborted()
      const url = new URL(repository.pulls_origin)
      url.pathname = repository.pulls_path.map(part => encodeURIComponent(part)).join('/')
      url.searchParams.set('state', 'open')
      // This is an existence query, not an operational page-size default.
      url.searchParams.set('limit', '1')
      const body = await (this.options.fetchJson ?? fetchJson)(url, policy.io_timeout_ms, policy.response_max_bytes, repository.access_file, signal)
      if (!Array.isArray(body) || body.some(pr => !pr || pr.state !== 'open')) throw new Error('pm_pr_response_invalid')
      return body.length > 0
    }))
    return results.some(Boolean)
  }
}

async function fetchJson(url: URL, timeoutMs: number, maxBytes: number, accessFile: string | undefined, signal: AbortSignal): Promise<unknown> {
  signal.throwIfAborted()
  const headers: Record<string, string> = { accept: 'application/json' }
  if (accessFile) {
    const credential = (await readFile(accessFile, { encoding: 'utf8', signal })).trim()
    if (!credential || /\s/.test(credential)) throw new Error('pm_access_file_invalid')
    headers.authorization = `token ${credential}`
  }
  // Never follow a redirect with a role credential to another origin.
  const response = await fetch(url, { headers, redirect: 'error', signal: AbortSignal.any([signal, AbortSignal.timeout(timeoutMs)]) })
  if (!response.ok) throw new Error('pm_observation_http_failed')
  if (!response.body) throw new Error('pm_observation_empty_body')
  const reader = response.body.getReader()
  const chunks: Uint8Array[] = []
  let bytes = 0
  try {
    for (;;) {
      const result = await reader.read()
      if (result.done) break
      bytes += result.value.byteLength
      if (bytes > maxBytes) throw new Error('pm_observation_response_bound_exceeded')
      chunks.push(result.value)
    }
    return JSON.parse(Buffer.concat(chunks).toString('utf8'))
  } finally { await reader.cancel().catch(() => {}) }
}
