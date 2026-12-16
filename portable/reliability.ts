import { ForgejoApiError } from '../portable/forge/forgejo_event_api.ts'
import { createHash } from 'node:crypto'

export function operation(...key: unknown[]) {
  return createHash('sha256').update(JSON.stringify(key)).digest('hex').slice(0, 32)
}

export class Failure extends Error {
  constructor(
    readonly code: string,
    readonly transient = true,
    readonly status?: number,
  ) {
    super(code)
  }
}
export function classify(e: unknown): Failure {
  if (e instanceof Failure) return e
  if (e instanceof ForgejoApiError)
    return new Failure(
      'forgejo',
      e.status === 404 || (e.recoverable && ![401, 403].includes(e.status ?? 0)),
      e.status ?? undefined,
    )
  if (e instanceof Error && ['TimeoutError', 'AbortError'].includes(e.name)) return new Failure('timeout')
  if (e instanceof SyntaxError) return new Failure('invalid_response')
  return new Failure('unavailable')
}
// Only code-controlled labels, verified IDs and numbers. Never serialize raw exceptions.
export function report(
  stage: string,
  fields: Record<string, string | number | boolean | undefined>,
  e?: unknown,
) {
  const f = e === undefined ? undefined : classify(e)
  const line = JSON.stringify({ stage, ...fields, error_code: f?.code, http_status: f?.status })
  if (f) console.warn(line)
  else console.log(line)
}
export function retry(e: unknown, attempt: number, age: number) {
  const f = classify(e)
  const delay = Math.round(
    Math.min(60000, 1000 * 2 ** Math.min(attempt - 1, 6)) * (0.8 + Math.random() * 0.4),
  )
  const park = !f.transient || attempt >= (f.status === 404 ? 4 : 8) || age >= 600000
  return {
    decision: park ? 'park' : 'retry',
    retry_after_ms: park ? 0 : delay,
    attempt,
    reason: f.code + (f.status ? '_' + f.status : ''),
  }
}
export function health(req: Request, live: boolean, read: () => Record<string, number | boolean | string>) {
  const path = new URL(req.url).pathname
  if (req.method !== 'GET' || !['/health', '/ready'].includes(path))
    return new Response(null, { status: 404 })
  if (path === '/health') return new Response(live ? 'ok' : 'stopping', { status: live ? 200 : 503 })
  try {
    const state = read()
    return Response.json(state, { status: live && state.ready ? 200 : 503 })
  } catch {
    return Response.json({ ready: false }, { status: 503 })
  }
}
