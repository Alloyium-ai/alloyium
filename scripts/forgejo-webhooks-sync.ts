#!/usr/bin/env bun
// Create or update the Forgejo webhooks that feed the forgejo-event-bridge (ticket 13658).
//
// One organisation hook per organisation and one user hook per user, from a versioned config file
// (config/forgejo-webhooks.<deployment>.json). The run is idempotent: it lists the hooks of each
// owner, finds the hook whose URL is the configured target, and creates it, updates its events and
// flags, or leaves it as it is. Without --apply it prints the plan only.
//
// Secrets: the admin token and the HMAC secret are read from files. Neither value is printed, logged
// or put in argv. The hook list response of Forgejo 11 contains `authorization_header` in clear
// text, so no API response body is ever printed either.
//
// Forgejo 11.0.1 facts this script depends on (routers/api/v1/utils/hook.go):
// - editHook does not change the secret. A secret change needs --rotate-secret, which deletes the
//   hook and creates it again (a new hook id; deliveries in that second are lost and the reconciler
//   covers them).
// - `package` events cannot be set through the API; the config refuses them.
import { readFileSync } from 'node:fs'
import { isLastPage, totalCount } from '../src/forgejo/forgejo_event_api.ts'

export const WEBHOOK_CONFIG_SCHEMA = 'alloyium.forgejo-webhooks.v1'

// API event names accepted by addHook/editHook in Forgejo 11.0.1, and the names the hook list
// returns for each (EventsArray). Protocol names, not tunables.
export const RETURNED_EVENT_NAMES: Readonly<Record<string, readonly string[]>> = Object.freeze({
  create: ['create'],
  delete: ['delete'],
  push: ['push'],
  release: ['release'],
  pull_request_only: ['pull_request'],
  pull_request_sync: ['pull_request_sync'],
  pull_request_label: ['pull_request_label'],
  pull_request_assign: ['pull_request_assign'],
  pull_request_milestone: ['pull_request_milestone'],
  pull_request_review: ['pull_request_review_approved', 'pull_request_review_rejected'],
  pull_request_review_request: ['pull_request_review_request'],
  pull_request_comment: ['pull_request_comment', 'pull_request_review_comment'],
})

export type WebhookConfig = {
  forgejoUrl: string
  targetUrl: string
  events: string[]
  branchFilter: string
  pageLimit: number
  orgs: string[]
  users: string[]
}

export type Scope = { kind: 'org' | 'user'; owner: string }
export type PlanAction = 'create' | 'update' | 'noop' | 'recreate'
export type PlanStep = { scope: Scope; action: PlanAction; hookId: number | null; duplicates: number[] }

const OWNER_RE = /^[A-Za-z0-9_][A-Za-z0-9._-]{0,99}$/

function httpUrl(raw: unknown, label: string): string {
  if (typeof raw !== 'string') throw new Error(`config_invalid:${label}`)
  let url: URL
  try { url = new URL(raw) } catch { throw new Error(`config_invalid:${label}`) }
  if (!/^https?:$/.test(url.protocol) || url.username || url.password || url.hash) throw new Error(`config_invalid:${label}`)
  return raw.replace(/\/+$/, '')
}

function ownerList(raw: unknown, label: string): string[] {
  if (!Array.isArray(raw) || !raw.every((item) => typeof item === 'string' && OWNER_RE.test(item))) throw new Error(`config_invalid:${label}`)
  return [...new Set(raw as string[])]
}

/** Validate the versioned config document. Errors name the field, never a value. */
export function parseWebhookConfig(raw: unknown): WebhookConfig {
  const doc = (typeof raw === 'object' && raw !== null ? raw : {}) as Record<string, unknown>
  if (doc.schema !== WEBHOOK_CONFIG_SCHEMA) throw new Error('config_invalid:schema')
  const events = doc.events
  if (!Array.isArray(events) || !events.length || !events.every((event) => typeof event === 'string' && RETURNED_EVENT_NAMES[event])) throw new Error('config_invalid:events')
  if (typeof doc.branch_filter !== 'string' || doc.branch_filter.length > 255) throw new Error('config_invalid:branch_filter')
  // The requested page size. Forgejo may answer fewer rows (MAX_RESPONSE_ITEMS); paging reads X-Total-Count or an empty page.
  if (!Number.isInteger(doc.page_limit) || (doc.page_limit as number) < 1 || (doc.page_limit as number) > 100) throw new Error('config_invalid:page_limit')
  const config: WebhookConfig = {
    forgejoUrl: httpUrl(doc.forgejo_url, 'forgejo_url'),
    targetUrl: httpUrl(doc.target_url, 'target_url'),
    events: [...new Set(events as string[])],
    branchFilter: doc.branch_filter,
    pageLimit: doc.page_limit as number,
    orgs: ownerList(doc.orgs ?? [], 'orgs'),
    users: ownerList(doc.users ?? [], 'users'),
  }
  if (!config.orgs.length && !config.users.length) throw new Error('config_invalid:no_owners')
  return config
}

export function expectedReturnedEvents(events: string[]): string[] {
  return [...new Set(events.flatMap((event) => RETURNED_EVENT_NAMES[event] ?? []))].sort()
}

export type ExistingHook = { id: number; url: string; events: string[]; active: boolean; contentType: string; branchFilter: string; type: string }

export function toExistingHook(raw: unknown): ExistingHook | null {
  const hook = (typeof raw === 'object' && raw !== null ? raw : {}) as Record<string, any>
  if (typeof hook.id !== 'number') return null
  const url = typeof hook.config?.url === 'string' ? hook.config.url : typeof hook.url === 'string' ? hook.url : ''
  return {
    id: hook.id,
    url,
    events: Array.isArray(hook.events) ? hook.events.filter((e: unknown) => typeof e === 'string').sort() : [],
    active: hook.active === true,
    contentType: typeof hook.content_type === 'string' ? hook.content_type : String(hook.config?.content_type ?? ''),
    branchFilter: typeof hook.branch_filter === 'string' ? hook.branch_filter : '',
    type: typeof hook.type === 'string' ? hook.type : '',
  }
}

/** Decide the action for one owner from its current hooks. Pure. */
export function planScope(scope: Scope, hooks: ExistingHook[], config: WebhookConfig, rotateSecret: boolean): PlanStep {
  const matches = hooks.filter((hook) => hook.url.replace(/\/+$/, '') === config.targetUrl)
  const [hook, ...duplicates] = matches
  const duplicateIds = duplicates.map((d) => d.id)
  if (!hook) return { scope, action: 'create', hookId: null, duplicates: [] }
  if (rotateSecret) return { scope, action: 'recreate', hookId: hook.id, duplicates: duplicateIds }
  const inSync = hook.active && hook.contentType === 'json' && hook.branchFilter === config.branchFilter
    && JSON.stringify(hook.events) === JSON.stringify(expectedReturnedEvents(config.events))
  return { scope, action: inSync ? 'noop' : 'update', hookId: hook.id, duplicates: duplicateIds }
}

export type ApiDeps = { fetchImpl: typeof fetch; baseUrl: string; token: string; tokenUser: string | null }

function scopePath(scope: Scope, deps: ApiDeps): { path: string; sudo: string | null } {
  if (scope.kind === 'org') return { path: `/api/v1/orgs/${encodeURIComponent(scope.owner)}/hooks`, sudo: null }
  // A user hook is created as that user. An admin token acts for another user with the Sudo header.
  const sudo = deps.tokenUser && deps.tokenUser.toLowerCase() === scope.owner.toLowerCase() ? null : scope.owner
  return { path: '/api/v1/user/hooks', sudo }
}

async function send(deps: ApiDeps, method: string, path: string, sudo: string | null, body?: unknown): Promise<{ data: unknown; headers: Headers }> {
  const headers: Record<string, string> = { authorization: `token ${deps.token}`, accept: 'application/json' }
  if (sudo) headers.sudo = sudo
  if (body !== undefined) headers['content-type'] = 'application/json'
  const res = await deps.fetchImpl(`${deps.baseUrl}${path}`, { method, headers, body: body === undefined ? undefined : JSON.stringify(body) })
  if (!res.ok) {
    await res.body?.cancel().catch(() => {})
    throw new Error(`forgejo_http_${res.status}:${method}`)
  }
  const text = await res.text()
  if (!text) return { data: null, headers: res.headers }
  try { return { data: JSON.parse(text), headers: res.headers } } catch { throw new Error(`forgejo_bad_json:${method}`) }
}

async function call(deps: ApiDeps, method: string, path: string, sudo: string | null, body?: unknown): Promise<unknown> {
  return (await send(deps, method, path, sudo, body)).data
}

export async function listScopeHooks(scope: Scope, deps: ApiDeps, pageLimit: number): Promise<ExistingHook[]> {
  const { path, sudo } = scopePath(scope, deps)
  const hooks = new Map<number, ExistingHook>()
  let seen = 0
  for (let page = 1; ; page++) {
    const { data, headers } = await send(deps, 'GET', `${path}?page=${page}&limit=${pageLimit}`, sudo)
    const list = Array.isArray(data) ? data : []
    seen += list.length
    const before = hooks.size
    for (const row of list) {
      const hook = toExistingHook(row)
      if (hook) hooks.set(hook.id, hook)
    }
    // A server that ignores `page` repeats a page; a page with no new hook also ends the list.
    if (isLastPage(list.length, seen, totalCount(headers)) || hooks.size === before) return [...hooks.values()]
  }
}

function hookBody(config: WebhookConfig, secret: string | null): Record<string, unknown> {
  const hookConfig: Record<string, string> = { url: config.targetUrl, content_type: 'json' }
  if (secret !== null) hookConfig.secret = secret
  return { type: 'forgejo', config: hookConfig, events: config.events, branch_filter: config.branchFilter, active: true }
}

/** Apply one plan step. The secret goes only into the request body of a create. */
export async function applyStep(step: PlanStep, config: WebhookConfig, secret: string, deps: ApiDeps): Promise<number | null> {
  const { path, sudo } = scopePath(step.scope, deps)
  if (step.action === 'noop') return step.hookId
  if (step.action === 'update') {
    await call(deps, 'PATCH', `${path}/${step.hookId}`, sudo, hookBody(config, null))
    return step.hookId
  }
  if (step.action === 'recreate') await call(deps, 'DELETE', `${path}/${step.hookId}`, sudo)
  const created = await call(deps, 'POST', path, sudo, hookBody(config, secret)) as { id?: number } | null
  return typeof created?.id === 'number' ? created.id : null
}

export function readSecretFile(path: string, label: string): string {
  const value = readFileSync(path, 'utf8').trim()
  if (!value) throw new Error(`secret_file_empty:${label}`)
  return value
}

function flag(args: string[], name: string): string | null {
  const index = args.indexOf(name)
  return index >= 0 && args[index + 1] && !args[index + 1].startsWith('--') ? args[index + 1] : null
}

export type RunOptions = { configPath: string; tokenFile: string; secretFile: string | null; apply: boolean; rotateSecret: boolean }

export function parseArgs(args: string[]): RunOptions {
  const configPath = flag(args, '--config')
  const tokenFile = flag(args, '--token-file')
  const secretFile = flag(args, '--secret-file')
  const apply = args.includes('--apply')
  if (!configPath || !tokenFile) throw new Error('usage: --config <file> --token-file <file> [--secret-file <file>] [--apply] [--rotate-secret]')
  if (apply && !secretFile) throw new Error('usage: --apply needs --secret-file')
  return { configPath, tokenFile, secretFile, apply, rotateSecret: args.includes('--rotate-secret') }
}

export async function run(options: RunOptions, fetchImpl: typeof fetch, out: (line: string) => void): Promise<PlanStep[]> {
  const config = parseWebhookConfig(JSON.parse(readFileSync(options.configPath, 'utf8')))
  const token = readSecretFile(options.tokenFile, 'token')
  const secret = options.secretFile ? readSecretFile(options.secretFile, 'secret') : null
  const base: ApiDeps = { fetchImpl, baseUrl: config.forgejoUrl, token, tokenUser: null }
  const me = await call(base, 'GET', '/api/v1/user', null) as { login?: string } | null
  const deps: ApiDeps = { ...base, tokenUser: typeof me?.login === 'string' ? me.login : null }
  const scopes: Scope[] = [...config.orgs.map((owner) => ({ kind: 'org' as const, owner })), ...config.users.map((owner) => ({ kind: 'user' as const, owner }))]
  const steps: PlanStep[] = []
  for (const scope of scopes) {
    const step = planScope(scope, await listScopeHooks(scope, deps, config.pageLimit), config, options.rotateSecret)
    const hookId = options.apply ? await applyStep(step, config, secret as string, deps) : step.hookId
    steps.push(step)
    out(JSON.stringify({ scope: scope.kind, owner: scope.owner, action: step.action, applied: options.apply, hook_id: hookId, duplicate_hook_ids: step.duplicates }))
  }
  return steps
}

if (import.meta.main) {
  try {
    await run(parseArgs(process.argv.slice(2)), fetch, (line) => process.stdout.write(`${line}\n`))
  } catch (err) {
    // The message is a closed code (config field, HTTP status, usage); it never carries a secret.
    process.stderr.write(`${JSON.stringify({ ok: false, error: String((err as Error)?.message ?? err) })}\n`)
    process.exit(1)
  }
}
