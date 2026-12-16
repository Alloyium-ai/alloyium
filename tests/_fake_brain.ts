// An in-memory fake of the agent-brain page API (brain revision 4a46705) for skill tool tests.
//
// It keeps the semantics the skill tools rely on, checked against the real brain in a throwaway
// container (see docs/skill-namespaces.md): the slug rule, create-only (If-None-Match: *) and
// If-Match writes under one lock with 412 bodies that carry the current page, body_sha256 over the
// exact body, authority fields merged from the current page, page/metadata/markdown reads, and a
// search that filters source, environment, status and supersession (equal or higher authority).
// Authority fields follow api.py `_page_store_payload` (revision 4a46705): a field the write omits
// keeps its stored value; a field sent as null is cleared (environment, status and authority then
// take their defaults). Search hides a page with `superseded_by` (authority.py `is_superseded`)
// and a stale, not-yet-valid or invalid page (authority.py `freshness_state`) unless asked.
// Semantic scores are a bag-of-words cosine: identical text scores 1.
import { createHash } from 'node:crypto'

const SLUG_RE = /^[a-z0-9][a-z0-9_-]*(?:\/[a-z0-9][a-z0-9_-]*)+$/
const RANK: Record<string, number> = { unverified: 0, advisory: 1, verified: 2, authoritative: 3 }

export type FakePage = {
  source_id: string
  slug: string
  type: string
  title: string
  body: string
  frontmatter: Record<string, any>
  environment: string
  status: string
  authority: string
  supersedes: string[]
  superseded_by: string[]
  valid_from: string | null
  valid_until: string | null
  fresh_until: string | null
  created_at: string
  updated_at: string
  body_sha256: string
  body_etag: string
  body_bytes: number
}

export type Fault =
  | { kind: 'network' }
  | { kind: 'http'; status: number; body?: string }
  /** The write commits, then the client sees a network error (a timeout after commit). */
  | { kind: 'commit-then-network' }

type Call = { method: string; path: string; headers: Record<string, string>; body?: any }

function sha(text: string): string {
  return createHash('sha256').update(text, 'utf8').digest('hex')
}

function tokens(text: string): string[] {
  return (text.toLowerCase().match(/[a-z0-9]+/g) ?? [])
}

function cosine(a: string[], b: string[]): number {
  const count = (list: string[]) => list.reduce((m, t) => m.set(t, (m.get(t) ?? 0) + 1), new Map<string, number>())
  const ca = count(a)
  const cb = count(b)
  let dot = 0
  for (const [t, n] of ca) dot += n * (cb.get(t) ?? 0)
  const norm = (m: Map<string, number>) => Math.sqrt([...m.values()].reduce((s, n) => s + n * n, 0))
  const d = norm(ca) * norm(cb)
  return d ? dot / d : 0
}

export class FakeBrain {
  readonly pages = new Map<string, FakePage>()
  readonly calls: Call[] = []
  private clock = Date.parse('2026-11-10T00:00:00Z')
  private faults: { match: (call: Call) => boolean; fault: Fault }[] = []

  /** The next request that `match` accepts gets `fault`, one time. */
  failNext(match: (call: Call) => boolean, fault: Fault): void {
    this.faults.push({ match, fault })
  }

  key(source: string, slug: string): string {
    return `${source}\u0000${slug}`
  }

  get(source: string, slug: string): FakePage | undefined {
    return this.pages.get(this.key(source, slug))
  }

  /** Put a page directly, as a legacy writer or an earlier release did. */
  seed(page: Partial<FakePage> & { source_id: string; slug: string; body: string }): FakePage {
    const now = this.tick()
    const full: FakePage = {
      type: 'skillpack', title: page.slug.split('/').pop()!, frontmatter: {}, environment: 'shared', status: 'active',
      authority: 'unverified', supersedes: [], superseded_by: [], valid_from: null, valid_until: null, fresh_until: null,
      created_at: now, updated_at: now,
      ...page,
      body_sha256: sha(page.body), body_etag: `"sha256:${sha(page.body)}"`, body_bytes: Buffer.byteLength(page.body),
    }
    this.pages.set(this.key(full.source_id, full.slug), full)
    return full
  }

  writes(): Call[] {
    return this.calls.filter((c) => c.method === 'POST' && c.path === '/api/pages')
  }

  readonly fetch = (async (input: RequestInfo | URL, init?: RequestInit): Promise<Response> => {
    const url = new URL(String(input))
    const headers: Record<string, string> = {}
    new Headers(init?.headers).forEach((v, k) => { headers[k] = v })
    const call: Call = { method: init?.method ?? 'GET', path: decodeURIComponent(url.pathname), headers, body: init?.body ? JSON.parse(String(init.body)) : undefined }
    this.calls.push(call)
    const i = this.faults.findIndex((f) => f.match(call))
    const fault = i >= 0 ? this.faults.splice(i, 1)[0].fault : undefined
    if (fault?.kind === 'network') throw new TypeError('fetch failed')
    if (fault?.kind === 'http') return new Response(fault.body ?? '{"error":"injected"}', { status: fault.status })
    const res = this.route(call)
    if (fault?.kind === 'commit-then-network') throw new TypeError('fetch failed after commit')
    return res
  }) as typeof fetch

  private tick(): string {
    this.clock += 1000
    return new Date(this.clock).toISOString().replace('.000Z', 'Z')
  }

  private route(call: Call): Response {
    if (call.method === 'POST' && call.path === '/api/sources') return json({ ok: true })
    if (call.method === 'POST' && call.path === '/api/pages') return this.upsert(call)
    if (call.method === 'POST' && call.path === '/api/search') return json(this.search(call.body))
    const md = /^\/md\/([^/]+)\/(.+)$/.exec(call.path)
    if (call.method === 'GET' && md) {
      const page = this.get(md[1], md[2])
      return page ? new Response(page.body, { status: 200, headers: { etag: page.body_etag } }) : json({ detail: 'missing' }, 404)
    }
    const meta = /^\/api\/pages\/([^/]+)\/(.+)\/metadata$/.exec(call.path)
    if (call.method === 'GET' && meta) return this.read(meta[1], meta[2], false)
    const page = /^\/api\/pages\/([^/]+)\/(.+)$/.exec(call.path)
    if (call.method === 'GET' && page) return this.read(page[1], page[2], true)
    return json({ detail: 'Not Found' }, 404)
  }

  private read(source: string, slug: string, withBody: boolean): Response {
    const page = this.get(source, slug)
    return page ? json(view(page, withBody)) : json({ detail: `page not found: ${source}:${slug}` }, 404)
  }

  private upsert(call: Call): Response {
    const p = call.body
    if (!SLUG_RE.test(p.slug)) return json({ detail: `invalid slug: '${p.slug}'; expected namespace/name` }, 400)
    const current = this.get(p.source_id, p.slug)
    const inm = call.headers['if-none-match']
    const im = call.headers['if-match']
    if (inm?.trim() === '*' && current) return json({ error: 'precondition_failed', detail: 'page already exists', ...view(current, false) }, 412)
    const expected = im ? /^(?:W\/\s*)?"?(?:sha256[:=])?([a-fA-F0-9]{64})"?$/.exec(im.trim())?.[1]?.toLowerCase() : undefined
    if (im && !expected) return json({ error: 'precondition_failed', detail: 'invalid If-Match sha256 etag', ...(current ? view(current, false) : {}) }, 412)
    if (expected && !current) return json({ error: 'precondition_failed', detail: 'page does not exist' }, 412)
    if (expected && current && current.body_sha256 !== expected) {
      return json({ error: 'precondition_failed', detail: 'current body_sha256 does not match If-Match', ...view(current, false) }, 412)
    }
    const now = this.tick()
    // Sent: the sent value (null clears). Omitted: the stored value. Then the default.
    const merge = <K extends AuthorityField>(field: K, dflt: FakePage[K]): FakePage[K] =>
      (Object.prototype.hasOwnProperty.call(p, field) ? p[field] : current?.[field]) ?? dflt
    const page: FakePage = {
      source_id: p.source_id, slug: p.slug, type: p.type ?? 'note', title: p.title ?? p.slug,
      body: p.body,
      frontmatter: { ...(p.frontmatter ?? {}) },
      environment: merge('environment', 'shared'), status: merge('status', 'active'), authority: merge('authority', 'unverified'),
      supersedes: merge('supersedes', []), superseded_by: merge('superseded_by', []),
      valid_from: merge('valid_from', null), valid_until: merge('valid_until', null), fresh_until: merge('fresh_until', null),
      created_at: current?.created_at ?? now, updated_at: now,
      body_sha256: sha(p.body), body_etag: `"sha256:${sha(p.body)}"`, body_bytes: Buffer.byteLength(p.body),
    }
    this.pages.set(this.key(page.source_id, page.slug), page)
    return json({ body_sha256: page.body_sha256, body_etag: page.body_etag, body_bytes: page.body_bytes, page: view(page, true) })
  }

  private search(q: any): any[] {
    const sources = new Set<string>([...(q.source_ids ?? []), ...(q.source_id ? [q.source_id] : [])])
    const envs = new Set<string>(q.environments ?? [])
    const statuses = new Set<string>(q.statuses ?? ['active'])
    const all = [...this.pages.values()]
    // As the brain (store.py superseded_page_refs): active superseders in the selected sources and
    // environments; a page that names itself in supersedes hides itself.
    const superseders = all.filter((p) => p.status === 'active' && (!sources.size || sources.has(p.source_id)) && (!envs.size || envs.has(p.environment)))
    const hidden = (page: FakePage) => superseders.some((s) => s.supersedes.some((ref) => ref === `${page.source_id}:${page.slug}` || ref === page.slug)
      && (RANK[s.authority] ?? 0) >= (RANK[page.authority] ?? 0))
    const qt = tokens(q.q)
    const scored = all
      .filter((p) => !sources.size || sources.has(p.source_id))
      .filter((p) => !envs.size || envs.has(p.environment))
      .filter((p) => statuses.has(p.status))
      .filter((p) => q.include_superseded || (!hidden(p) && !p.superseded_by.length))
      .filter((p) => q.include_stale || !outOfDate(p, Date.now()))
      .map((p) => {
        const pt = tokens(`${p.title} ${p.body}`)
        const score = q.mode === 'fts' ? (qt.every((t) => pt.includes(t)) ? 1 : 0) : cosine(qt, pt)
        return { p, score }
      })
      .filter(({ score }) => q.mode === 'fts' ? score > 0 : score > 0.01)
      .sort((a, b) => b.score - a.score)
      .slice(0, q.limit ?? 10)
    return scored.map(({ p, score }) => ({ ...view(p, false), snippet: p.body.slice(0, 220), score, freshness: 'undated', is_superseded: false }))
  }
}

type AuthorityField = 'environment' | 'status' | 'authority' | 'supersedes' | 'superseded_by' | 'valid_from' | 'valid_until' | 'fresh_until'

/** authority.py freshness_state: stale, not yet valid, or an unparsable date. */
function outOfDate(page: FakePage, nowMs: number): boolean {
  const at = (value: string | null) => (value === null ? undefined : Date.parse(value))
  const [from, until, fresh] = [at(page.valid_from), at(page.valid_until), at(page.fresh_until)]
  if ([from, until, fresh].some((value) => value !== undefined && !Number.isFinite(value))) return true
  return (from !== undefined && nowMs < from) || (until !== undefined && nowMs > until) || (fresh !== undefined && nowMs > fresh)
}

function view(page: FakePage, withBody: boolean): Record<string, any> {
  const { body, ...rest } = page
  return withBody ? { ...rest, body } : rest
}

function json(value: unknown, status = 200): Response {
  return new Response(JSON.stringify(value), { status, headers: { 'content-type': 'application/json' } })
}
