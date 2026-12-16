import { readFileSync } from 'node:fs'
import {
  ForgejoApiError,
  apiStatusRecoverable,
  HttpForgejoReader,
  isLastPage,
  totalCount,
} from '../portable/forge/forgejo_event_api.ts'
import type { Hint } from '../portable/forge/forgejo_event_webhook.ts'

// Only operator configuration can select an origin. Never follow a URL from a payload.
export const owner = 'alloyium'
export const name = 'hello-alloyium'
export const fullName = owner + '/' + name
export const publisher = 'forge-events'
export const bot = 'alloyium-review'
export const durable = 'alloyium-code-review'
export const route = '/hooks/forgejo'
export const maxHook = 2 * 1024 * 1024
export const root = process.env.SDLC_ROOT ?? ''
export function file(path: string) {
  const data = readFileSync(root + path, 'utf8').trim()
  if (!data) throw new Error('Missing SDLC credential')
  return data
}
export function target() {
  const id = Number(file('/target/repo'))
  if (!(Number.isSafeInteger(id) && id > 0)) throw new Error('Invalid repository identity')
  return id
}
export function pullHint(id: number, number: number): Hint {
  if (!(Number.isSafeInteger(number) && number > 0)) throw new Error('Invalid pull number')
  return { kind: 'pr', number, object: 'pr:' + number, repo: { id, owner, name, fullName } }
}
export function api(token: string) {
  const baseUrl = process.env.FORGE_URL ?? 'http://forgejo:3000'
  const reader = new HttpForgejoReader({
    baseUrl,
    token: () => token,
    timeoutMs: 8000,
    pageLimit: 50,
    maxPages: 100,
  })
  async function request(path: string, body?: string) {
    const response = await fetch(baseUrl + '/api/v1/repos/' + fullName + path, {
      headers: { Authorization: 'token ' + token, 'Content-Type': 'application/json' },
      method: body ? 'POST' : 'GET',
      body: body ? JSON.stringify({ body }) : undefined,
      redirect: 'error',
      signal: AbortSignal.timeout(12000),
    })
    if (!response.ok) {
      await response.body?.cancel()
      throw new ForgejoApiError(response.status, apiStatusRecoverable(response.status), 'forgejo_http')
    }
    return response
  }
  async function* pages(path: string) {
    let total = 0
    for (let page = 1; page <= 100; page++) {
      const response = await request(path + (path.includes('?') ? '&' : '?') + 'limit=50&page=' + page)
      const rows = await response.json()
      if (!Array.isArray(rows)) throw new Error('Unexpected Forgejo response')
      yield* rows
      total += rows.length
      if (isLastPage(rows.length, total, totalCount(response.headers))) return
    }
    throw new Error('Forgejo pagination limit')
  }
  return { reader, request, pages }
}
export type Forge = ReturnType<typeof api>
export function serviceStatus(req: Request, ready: boolean) {
  if (req.method !== 'GET' || new URL(req.url).pathname !== '/health')
    return new Response(null, { status: 404 })
  return new Response(ready ? 'ok' : 'waiting', { status: ready ? 200 : 503 })
}
