// Read-only Forgejo API client of the forgejo-event-bridge (ticket 13658, design 3.1 and 9.5).
// It reads only what an envelope carries: ids, refs, SHAs, states and times. It never reads a title,
// a body or a diff into the event path. The token comes from a mounted file and is sent only in the
// Authorization header; no error text includes it.

export type ApiPull = {
  number: number
  repoId: number
  repoFullName: string
  state: string
  draft: boolean
  merged: boolean
  author: string | null
  baseRef: string
  baseSha: string | null
  headRef: string
  headSha: string
  mergeCommitSha: string | null
  labels: string[]
  createdAt: string | null
  updatedAt: string | null
  closedAt: string | null
  mergedAt: string | null
}

export type ApiReview = {
  id: number
  state: string
  reviewer: string | null
  commitId: string | null
  official: boolean
  stale: boolean
  dismissed: boolean
  submittedAt: string | null
  updatedAt: string | null
}

export type ApiRelease = { id: number; tag: string; draft: boolean; prerelease: boolean; publishedAt: string | null; createdAt: string | null }
export type ApiRepo = { id: number; fullName: string }

export interface ForgejoReader {
  /** The repository behind owner/name; its id is checked against the delivery before any event is built. */
  getRepo(owner: string, repo: string): Promise<ApiRepo | null>
  getPull(owner: string, repo: string, number: number): Promise<ApiPull | null>
  listReviews(owner: string, repo: string, number: number): Promise<ApiReview[]>
  getBranchSha(owner: string, repo: string, branch: string): Promise<string | null>
  getTagSha(owner: string, repo: string, tag: string): Promise<string | null>
  getRelease(owner: string, repo: string, id: number): Promise<ApiRelease | null>
}

/** A failed API call. `recoverable` faults are retried with backoff; the delivery stays in the spool. */
export class ForgejoApiError extends Error {
  constructor(readonly status: number | null, readonly recoverable: boolean, readonly code: string) {
    super(code)
    this.name = 'ForgejoApiError'
  }
}

/** 401 and 403 are recoverable: a token or a grant can be fixed with no change to the delivery. */
export function apiStatusRecoverable(status: number): boolean {
  return status === 401 || status === 403 || status === 408 || status === 409 || status === 425 || status === 429 || status >= 500
}

export type ForgejoReaderOptions = {
  baseUrl: string
  token: () => string | null
  timeoutMs: number
  pageLimit: number
  maxPages: number
  fetchImpl?: typeof fetch
  onLatency?: (ms: number, ok: boolean) => void
  now?: () => number
}

/**
 * One URL path segment. An empty, '.' or '..' segment (encodeURIComponent keeps dots) would let the
 * URL parser change the endpoint that receives the token, so it is refused before any request.
 */
export function pathSegment(value: string): string {
  if (!value || value === '.' || value === '..' || value.includes('/')) throw new ForgejoApiError(null, false, 'forgejo_api_bad_path')
  return encodeURIComponent(value)
}

function encodePath(value: string): string {
  return value.split('/').map(pathSegment).join('/')
}

function rec(value: unknown): Record<string, any> {
  return typeof value === 'object' && value !== null && !Array.isArray(value) ? value as Record<string, any> : {}
}

function str(value: unknown): string | null {
  return typeof value === 'string' && value ? value : null
}

function int(value: unknown): number | null {
  return typeof value === 'number' && Number.isSafeInteger(value) ? value : null
}

/** `X-Total-Count` of a list response, or null when it is absent or not a count. */
export function totalCount(headers: Headers): number | null {
  const raw = headers.get('x-total-count')?.trim()
  return raw && /^\d+$/.test(raw) ? Number(raw) : null
}

/**
 * The end of a paged list. The server may cap a page below the requested limit (Forgejo
 * `MAX_RESPONSE_ITEMS`), so a short page is not the end: only an empty page or `X-Total-Count` is.
 */
export function isLastPage(rowsOnPage: number, seen: number, total: number | null): boolean {
  return rowsOnPage === 0 || (total !== null && seen >= total)
}

export function toApiPull(raw: unknown): ApiPull | null {
  const pull = rec(raw)
  const base = rec(pull.base)
  const head = rec(pull.head)
  const number = int(pull.number)
  const repoId = int(base.repo_id) ?? int(rec(base.repo).id)
  const headSha = str(head.sha)
  if (!number || !repoId || !headSha || !str(base.ref) || !str(head.ref)) return null
  const labels = Array.isArray(pull.labels) ? pull.labels.map((label: unknown) => str(rec(label).name)).filter((name): name is string => !!name) : []
  return {
    number,
    repoId,
    repoFullName: str(rec(base.repo).full_name) ?? '',
    state: str(pull.state) ?? 'unknown',
    draft: pull.draft === true,
    merged: pull.merged === true,
    author: str(rec(pull.user).login),
    baseRef: base.ref,
    baseSha: str(base.sha),
    headRef: head.ref,
    headSha,
    mergeCommitSha: str(pull.merge_commit_sha),
    labels: [...new Set(labels)].sort(),
    createdAt: str(pull.created_at),
    updatedAt: str(pull.updated_at),
    closedAt: str(pull.closed_at),
    mergedAt: str(pull.merged_at),
  }
}

export function toApiReview(raw: unknown): ApiReview | null {
  const review = rec(raw)
  const id = int(review.id)
  if (!id) return null
  return {
    id,
    state: str(review.state) ?? '',
    reviewer: str(rec(review.user).login),
    commitId: str(review.commit_id),
    official: review.official === true,
    stale: review.stale === true,
    dismissed: review.dismissed === true,
    submittedAt: str(review.submitted_at),
    updatedAt: str(review.updated_at),
  }
}

export function toApiRepo(raw: unknown): ApiRepo | null {
  const repo = rec(raw)
  const id = int(repo.id)
  const fullName = str(repo.full_name)
  return id && fullName ? { id, fullName } : null
}

export function toApiRelease(raw: unknown): ApiRelease | null {
  const release = rec(raw)
  const id = int(release.id)
  const tag = str(release.tag_name)
  if (!id || !tag) return null
  return { id, tag, draft: release.draft === true, prerelease: release.prerelease === true, publishedAt: str(release.published_at), createdAt: str(release.created_at) }
}

export class HttpForgejoReader implements ForgejoReader {
  private readonly fetchImpl: typeof fetch
  private readonly now: () => number

  constructor(private readonly opts: ForgejoReaderOptions) {
    this.fetchImpl = opts.fetchImpl ?? fetch
    this.now = opts.now ?? Date.now
  }

  private repoPath(owner: string, repo: string): string {
    return `${this.opts.baseUrl}/api/v1/repos/${pathSegment(owner)}/${pathSegment(repo)}`
  }

  /** GET one JSON document. 404 gives null; any other non-2xx raises a classified error. */
  private async getJson(url: string): Promise<unknown | null> {
    return (await this.request(url))?.data ?? null
  }

  /** GET one page of a list and its `X-Total-Count`. A 404 is an empty last page. */
  private async getPage(url: string): Promise<{ rows: unknown[]; total: number | null }> {
    const got = await this.request(url)
    return { rows: Array.isArray(got?.data) ? got.data : [], total: got ? totalCount(got.headers) : null }
  }

  private async request(url: string): Promise<{ data: unknown; headers: Headers } | null> {
    const token = this.opts.token()
    if (!token) throw new ForgejoApiError(null, true, 'forgejo_token_unavailable')
    const started = this.now()
    let res: Response
    try {
      res = await this.fetchImpl(url, { headers: { authorization: `token ${token}`, accept: 'application/json' }, signal: AbortSignal.timeout(this.opts.timeoutMs) })
    } catch (err) {
      this.opts.onLatency?.(this.now() - started, false)
      throw new ForgejoApiError(null, true, (err as Error)?.name === 'TimeoutError' ? 'forgejo_api_timeout' : 'forgejo_api_unreachable')
    }
    this.opts.onLatency?.(this.now() - started, res.ok || res.status === 404)
    if (res.status === 404) { await res.body?.cancel().catch(() => {}); return null }
    if (!res.ok) {
      await res.body?.cancel().catch(() => {})
      throw new ForgejoApiError(res.status, apiStatusRecoverable(res.status), `forgejo_api_http_${res.status}`)
    }
    try { return { data: await res.json(), headers: res.headers } } catch { throw new ForgejoApiError(res.status, true, 'forgejo_api_bad_json') }
  }

  async getRepo(owner: string, repo: string): Promise<ApiRepo | null> {
    const raw = await this.getJson(this.repoPath(owner, repo))
    if (raw === null) return null
    const parsed = toApiRepo(raw)
    if (!parsed) throw new ForgejoApiError(200, false, 'forgejo_api_repo_shape')
    return parsed
  }

  async getPull(owner: string, repo: string, number: number): Promise<ApiPull | null> {
    const raw = await this.getJson(`${this.repoPath(owner, repo)}/pulls/${number}`)
    if (raw === null) return null
    const pull = toApiPull(raw)
    if (!pull) throw new ForgejoApiError(200, false, 'forgejo_api_pull_shape')
    return pull
  }

  async listReviews(owner: string, repo: string, number: number): Promise<ApiReview[]> {
    const reviews: ApiReview[] = []
    let seen = 0
    for (let page = 1; page <= this.opts.maxPages; page++) {
      const { rows, total } = await this.getPage(`${this.repoPath(owner, repo)}/pulls/${number}/reviews?page=${page}&limit=${this.opts.pageLimit}`)
      seen += rows.length
      for (const row of rows) {
        const review = toApiReview(row)
        if (review) reviews.push(review)
      }
      if (isLastPage(rows.length, seen, total)) return reviews
    }
    // A retry reads the same pages again, so this is not recoverable; raise sdlc.bridge.api_max_pages.
    throw new ForgejoApiError(200, false, 'forgejo_api_review_pages_exceeded')
  }

  async getBranchSha(owner: string, repo: string, branch: string): Promise<string | null> {
    const raw = await this.getJson(`${this.repoPath(owner, repo)}/branches/${encodePath(branch)}`)
    return raw === null ? null : str(rec(rec(raw).commit).id)
  }

  async getTagSha(owner: string, repo: string, tag: string): Promise<string | null> {
    const raw = await this.getJson(`${this.repoPath(owner, repo)}/tags/${encodePath(tag)}`)
    return raw === null ? null : str(rec(rec(raw).commit).sha) ?? str(rec(raw).id)
  }

  async getRelease(owner: string, repo: string, id: number): Promise<ApiRelease | null> {
    const raw = await this.getJson(`${this.repoPath(owner, repo)}/releases/${id}`)
    return raw === null ? null : toApiRelease(raw)
  }
}
