import { existsSync, readFileSync } from 'node:fs'
import { AccessTokenIssuerTools } from '../access/access_token_issuer.ts'

type ToolResult = { content: { type: 'text'; text: string }[]; isError?: boolean }
type ForgejoOwnerKind = 'auto' | 'org' | 'user' | 'admin_user'
type RepoCreateRoute = { ok: true; kind: Exclude<ForgejoOwnerKind, 'auto'>; path: string; scope: string; authenticatedUser?: string }
type RepoCreateRouteResult = RepoCreateRoute | Record<string, any>

export interface ForgejoToolsOpts {
  /** Read the authenticated DB -> Redis configuration for each request. */
  readConfiguration?: () => Promise<Partial<ForgejoToolsOpts> | null>

  access: AccessTokenIssuerTools
  agentId?: string
  forgejoUrl?: string
  apiToken?: string
  tokenPath?: string
  timeoutMs?: number
  fetchImpl?: typeof fetch
}

const DEFAULT_TIMEOUT_MS = 10_000
const OWNER_RE = /^[A-Za-z0-9_.-]{1,100}$/
const REPO_RE = /^[A-Za-z0-9_.-]{1,100}$/
const MAX_DESCRIPTION_CHARS = 512

function stripSlash(url: string): string {
  return url.replace(/\/+$/, '')
}

export class ForgejoTools {
  private readonly access: AccessTokenIssuerTools
  private get forgejoUrl(): string {
    return stripSlash((this.opts.forgejoUrl ?? process.env.FORGEJO_URL ?? '').trim())
  }
  private readonly apiToken: string
  private readonly timeoutMs: number
  private readonly fetchImpl: typeof fetch

  static readonly TOOL_NAMES = ['a2a_forgejo_create_repo'] as const

  static readonly INSTRUCTIONS =
    ' You also have a host-brokered Forgejo helper tool: a2a_forgejo_create_repo. ' +
    'It authorizes the current A2A identity with a narrow lease such as ' +
    'forgejo:org:<owner>:repo:create or forgejo:user:<owner>:repo:create, then creates the repository through the host-side ' +
    'Forgejo API using server-held credentials. It never returns or logs raw tokens. ' +
    'Use this for project onboarding; ordinary developer/reviewer agents should use ' +
    'repo-scoped Forgejo permissions only after the repository exists.'

  constructor(private readonly opts: ForgejoToolsOpts) {
    this.access = opts.access
    this.apiToken = configuredForgejoToken(opts.apiToken, opts.tokenPath).trim()
    this.timeoutMs = (opts.timeoutMs ?? Number(process.env.FORGEJO_TOOL_TIMEOUT_MS ?? DEFAULT_TIMEOUT_MS)) || DEFAULT_TIMEOUT_MS
    this.fetchImpl = opts.fetchImpl ?? fetch
  }

  handles(name: string): boolean {
    return (ForgejoTools.TOOL_NAMES as readonly string[]).includes(name)
  }


  private async configuredClient(): Promise<ForgejoTools> {
    const config = await this.opts.readConfiguration?.()
    return new ForgejoTools({ ...this.opts, forgejoUrl: '', ...(config ?? {}), readConfiguration: undefined })
  }

  async listToolsLive(): Promise<any[]> {
    if (!this.opts.readConfiguration) return this.listTools()
    try { return (await this.configuredClient()).listTools() } catch { return [] }
  }

  listTools(): any[] {
    if (!this.forgejoUrl) return []
    return [
      {
        name: 'a2a_forgejo_create_repo',
        description:
          'Create a new repository under a Forgejo org or user owner after authorizing ' +
          'a narrow repo-create scope. Returns sanitized repository metadata; never credentials.',
        inputSchema: {
          type: 'object',
          additionalProperties: false,
          properties: {
            owner: { type: 'string', minLength: 1, maxLength: 100, description: 'Forgejo organization/owner, e.g. sample-owner.' },
            owner_kind: { enum: ['auto', 'org', 'user', 'admin_user'], default: 'auto', description: 'Owner route. auto resolves org, authenticated user, then admin-user route.' },
            name: { type: 'string', minLength: 1, maxLength: 100, description: 'Repository name.' },
            description: { type: 'string', maxLength: MAX_DESCRIPTION_CHARS, description: 'Optional repository description.' },
            private: { type: 'boolean', description: 'Create a private repo. Defaults to true.' },
            auto_init: { type: 'boolean', description: 'Create an initial commit. Defaults to true.' },
            default_branch: { type: 'string', maxLength: 100, description: 'Optional default branch. Defaults to Forgejo server policy.' },
            ttl_sec: { type: 'integer', minimum: 1, maximum: 900, description: 'Optional authorization lease TTL. Defaults to 300.' },
          },
          required: ['owner', 'name'],
        },
      },
    ]
  }

  async callTool(name: string, args: Record<string, any> = {}): Promise<ToolResult> {
    if (this.opts.readConfiguration) {
      try { return await (await this.configuredClient()).callTool(name, args) }
      catch { return this.result({ ok: false, error: 'forgejo_configuration_unavailable' }, true) }
    }
    if (this.handles(name) && !this.forgejoUrl) return this.result({ ok: false, error: 'forgejo_not_configured' }, true)
    try {
      switch (name) {
        case 'a2a_forgejo_create_repo':
          return this.result(await this.createRepo(args))
        default:
          return this.result({ ok: false, error: 'unknown_tool', detail: name }, true)
      }
    } catch (e) {
      return this.result({ ok: false, error: 'forgejo_tool_failed', detail: e instanceof Error ? e.message : String(e) }, true)
    }
  }

  private result(obj: Record<string, any>, forceError = false): ToolResult {
    const isError = forceError || obj.ok === false
    return { content: [{ type: 'text', text: JSON.stringify(obj) }], ...(isError ? { isError: true } : {}) }
  }

  private async createRepo(args: Record<string, any>): Promise<Record<string, any>> {
    const owner = boundedId(args.owner, OWNER_RE)
    const ownerKind = asOwnerKind(args.owner_kind)
    const name = boundedId(args.name, REPO_RE)
    const description = optionalText(args.description, MAX_DESCRIPTION_CHARS)
    const privateRepo = args.private === undefined ? true : args.private === true
    const autoInit = args.auto_init === undefined ? true : args.auto_init === true
    const defaultBranch = optionalBranch(args.default_branch)
    const ttlSec = asTtlSec(args.ttl_sec, 300)
    if (!owner || !ownerKind || !name || !ttlSec || defaultBranch === null) return { ok: false, error: 'bad_request' }

    if (!this.apiToken) return { ok: false, error: 'forgejo_token_unavailable' }
    const route = await this.resolveCreateRoute(owner, ownerKind)
    if (!route.ok) return route
    const authorization = await this.authorizeScope(route.scope, ttlSec)
    if (!authorization.ok) return { ok: false, error: authorization.error, detail: authorization.detail, owner_kind: route.kind }

    const payload: Record<string, any> = {
      name,
      private: privateRepo,
      auto_init: autoInit,
    }
    if (description) payload.description = description
    if (defaultBranch) payload.default_branch = defaultBranch

    try {
      const created = await this.fetchJson(route.path, {
        method: 'POST',
        body: JSON.stringify(payload),
      })
      return {
        ok: true,
        owner,
        owner_kind: route.kind,
        name,
        authorization,
        repository: publicRepo(created),
      }
    } catch (e) {
      if (e instanceof ForgejoHttpError) {
        return {
          ok: false,
          error: e.status === 409 ? 'forgejo_repo_exists' : e.status === 403 ? 'forgejo_forbidden' : e.status === 404 ? 'forgejo_owner_not_found' : 'forgejo_http_error',
          status: e.status,
          detail: e.detail,
          owner_kind: route.kind,
          authorization,
        }
      }
      throw e
    }
  }

  private async resolveCreateRoute(owner: string, ownerKind: ForgejoOwnerKind): Promise<RepoCreateRouteResult> {
    if (ownerKind === 'org') return orgRoute(owner)
    if (ownerKind === 'user') {
      const user = await this.authenticatedUser()
      if (!sameOwner(user, owner)) return { ok: false, error: 'forgejo_owner_mismatch', owner_kind: 'user', owner, authenticated_user: user || null }
      return userRoute(owner, user)
    }
    if (ownerKind === 'admin_user') return adminUserRoute(owner)

    const org = await this.ownerExists(`/api/v1/orgs/${encodeURIComponent(owner)}`)
    if (org) return orgRoute(owner)
    const user = await this.authenticatedUser()
    if (sameOwner(user, owner)) return userRoute(owner, user)
    return adminUserRoute(owner)
  }

  private async ownerExists(path: string): Promise<boolean> {
    try {
      await this.fetchJson(path)
      return true
    } catch (e) {
      if (e instanceof ForgejoHttpError && e.status === 404) return false
      throw e
    }
  }

  private async authenticatedUser(): Promise<string | undefined> {
    const user = await this.fetchJson('/api/v1/user')
    return typeof user === 'object' && user !== null
      ? stringField(user as Record<string, unknown>, 'login') ?? stringField(user as Record<string, unknown>, 'username')
      : undefined
  }

  private async authorizeScope(scope: string, ttlSec: number): Promise<Record<string, any>> {
    const res = await this.access.callTool('a2a_issue_scoped_token', {
      requested_scope: scope,
      ttl_sec: ttlSec,
    })
    const body = parseToolJson(res)
    if (!body.ok) return { ok: false, error: 'forgejo_scope_denied', detail: body.error ?? 'access_denied' }
    return {
      ok: true,
      delivery: body.delivery,
      token_ref: typeof body.token_ref === 'string' ? body.token_ref : undefined,
      scope: body.scope,
      expires_at: body.expires_at,
    }
  }

  private async fetchJson(path: string, init: RequestInit = {}): Promise<unknown> {
    const url = new URL(path, `${this.forgejoUrl}/`)
    const headers = new Headers(init.headers)
    headers.set('authorization', `token ${this.apiToken}`)
    if (init.body && !headers.has('content-type')) headers.set('content-type', 'application/json')
    const res = await this.fetchImpl(url, {
      ...init,
      headers,
      signal: AbortSignal.timeout(this.timeoutMs),
    })
    const text = await res.text()
    let parsed: unknown = undefined
    if (text.trim()) {
      try { parsed = JSON.parse(text) } catch { parsed = text.slice(0, 500) }
    }
    if (!res.ok) throw new ForgejoHttpError(res.status, parsed)
    return parsed
  }
}

class ForgejoHttpError extends Error {
  readonly status: number
  readonly detail?: string

  constructor(status: number, body: unknown) {
    super(`forgejo_http_${status}`)
    this.status = status
    this.detail = typeof body === 'object' && body !== null && typeof (body as any).message === 'string'
      ? (body as any).message
      : typeof body === 'object' && body !== null && typeof (body as any).detail === 'string'
        ? (body as any).detail
        : typeof body === 'string'
          ? body.slice(0, 300)
          : undefined
  }
}

function configuredForgejoToken(explicit?: string, explicitPath?: string): string {
  // An explicit empty live credential revokes access; only omission uses the legacy adapter.
  if (explicit !== undefined) return explicit.trim()
  const paths = [
    explicitPath,
    process.env.FORGEJO_CODEX_GW_PUSH_PAT_PATH,
    process.env.FORGEJO_PUSH_TOKEN_PATH,
    process.env.FORGEJO_ORCHESTRATOR_TOKEN_PATH,
    process.env.FORGEJO_TOKEN_PATH,
    '/run/secrets/forgejo-orchestrator-token',
    '/run/secrets/forgejo-token',
  ].filter((value): value is string => !!value?.trim())
  for (const path of paths) {
    try {
      if (existsSync(path)) {
        const value = readFileSync(path, 'utf8').trim()
        if (value) return value
      }
    } catch {}
  }
  for (const key of ['FORGEJO_ORCHESTRATOR_TOKEN', 'FORGEJO_API_TOKEN', 'FORGEJO_TOKEN', 'FORGEJO_CODEX_GW_PUSH_PAT']) {
    const value = process.env[key]?.trim()
    if (value) return value
  }
  return ''
}

function parseToolJson(res: ToolResult): Record<string, any> {
  try {
    const parsed = JSON.parse(res.content?.[0]?.text ?? '{}')
    return parsed && typeof parsed === 'object' && !Array.isArray(parsed) ? parsed as Record<string, any> : { ok: false, error: 'bad_tool_result' }
  } catch {
    return { ok: false, error: 'bad_tool_result' }
  }
}

function asOwnerKind(value: unknown): ForgejoOwnerKind | null {
  if (value === undefined || value === null || value === '') return 'auto'
  if (typeof value !== 'string') return null
  const out = value.trim().toLowerCase().replace(/-/g, '_')
  return out === 'auto' || out === 'org' || out === 'user' || out === 'admin_user' ? out : null
}

function orgRoute(owner: string): RepoCreateRoute {
  return { ok: true, kind: 'org', path: `/api/v1/orgs/${encodeURIComponent(owner)}/repos`, scope: `forgejo:org:${owner}:repo:create` }
}

function userRoute(owner: string, authenticatedUser?: string): RepoCreateRoute {
  return { ok: true, kind: 'user', path: '/api/v1/user/repos', scope: `forgejo:user:${owner}:repo:create`, authenticatedUser }
}

function adminUserRoute(owner: string): RepoCreateRoute {
  return { ok: true, kind: 'admin_user', path: `/api/v1/admin/users/${encodeURIComponent(owner)}/repos`, scope: `forgejo:admin-user:${owner}:repo:create` }
}

function sameOwner(a: string | undefined, b: string): boolean {
  return !!a && a.toLowerCase() === b.toLowerCase()
}

function stringField(obj: Record<string, unknown>, key: string): string | undefined {
  const value = obj[key]
  return typeof value === 'string' && value.trim() ? value.trim() : undefined
}

function boundedId(value: unknown, re: RegExp): string | null {
  if (typeof value !== 'string') return null
  const out = value.trim()
  return re.test(out) ? out : null
}

function optionalText(value: unknown, max: number): string | undefined {
  if (value === undefined || value === null || value === '') return undefined
  if (typeof value !== 'string') return undefined
  const out = value.trim()
  return out && out.length <= max ? out : undefined
}

function optionalBranch(value: unknown): string | undefined | null {
  if (value === undefined || value === null || value === '') return undefined
  if (typeof value !== 'string') return null
  const out = value.trim()
  if (!out || out.length > 100) return null
  if (out.includes('..') || out.includes('//') || out.startsWith('/') || out.endsWith('/')) return null
  if (out.startsWith('.') || out.endsWith('.') || out.endsWith('.lock')) return null
  if (/[~^:?*[\]\\\s\0]/.test(out)) return null
  return out
}

function asTtlSec(value: unknown, fallback: number): number | null {
  const n = value === undefined || value === null || value === '' ? fallback : Number(value)
  if (!Number.isInteger(n) || n < 1 || n > 900) return null
  return n
}

function publicRepo(value: unknown): Record<string, unknown> | unknown {
  if (!value || typeof value !== 'object' || Array.isArray(value)) return value
  const repo = value as Record<string, any>
  return {
    id: repo.id,
    name: repo.name,
    full_name: repo.full_name ?? repo.fullName,
    private: repo.private,
    fork: repo.fork,
    empty: repo.empty,
    default_branch: repo.default_branch,
    html_url: repo.html_url,
    clone_url: repo.clone_url,
    ssh_url: repo.ssh_url,
    created_at: repo.created_at,
    updated_at: repo.updated_at,
  }
}
