// Brain page I/O shapes shared by the note tools (brain_tools.ts) and the skill tools
// (skill_tools.ts). One optimistic-write path serves both: create-only (`If-None-Match: *`) or
// `If-Match: <etag>`; a precondition failure never overwrites and is returned as data.

export type ReqResult =
  | { ok: true; status: number; text: string; etag?: string }
  | { ok: false; kind: 'network' | 'http'; status?: number; error: string; text?: string }

export type WriteCondition = { ifNoneMatch: true } | { ifMatch: string }

export const BRAIN_AUTHORITIES = ['unverified', 'advisory', 'verified', 'authoritative'] as const
export type BrainAuthority = typeof BRAIN_AUTHORITIES[number]

export function isBrainAuthority(value: unknown): value is BrainAuthority {
  return (BRAIN_AUTHORITIES as readonly unknown[]).includes(value)
}

// Agent Brain's SHA256_ETAG_RE is used for page preconditions.
const ETAG_RE = /^(?:W\/\s*)?"?(?:sha256[:=])?([a-fA-F0-9]{64})"?$/

export function etagDigest(etag: unknown): string | undefined {
  return typeof etag === 'string' ? ETAG_RE.exec(etag.trim())?.[1]?.toLowerCase() : undefined
}

export type WriteOutcome =
  | { kind: 'saved'; page: Record<string, any>; bodyEtag?: string }
  /** HTTP 412. `current` is the parsed brain body; it has page fields only when the page exists. */
  | { kind: 'precondition'; detail: string; current?: Record<string, any> }
  | { kind: 'error'; error: string }

/** The I/O a tool needs from the brain client. BrainTools implements it. */
export interface BrainPageIo {
  readonly brainUrl: string
  req(url: string, init: RequestInit): Promise<ReqResult>
  ensureSource(source: string): Promise<{ ok: true } | { ok: false; error: string }>
  writePage(payload: Record<string, unknown>, condition: WriteCondition): Promise<WriteOutcome>
}

export function writeHeaders(condition: WriteCondition): Record<string, string> {
  return 'ifMatch' in condition ? { 'if-match': condition.ifMatch } : { 'if-none-match': '*' }
}

/** Map one brain POST /api/pages response to a write outcome. */
export function writeOutcome(r: ReqResult): WriteOutcome {
  if (!r.ok) {
    if (r.kind === 'http' && r.status === 412) {
      const current = parseJson<Record<string, any>>(r.text ?? '')
      return { kind: 'precondition', detail: current?.detail ?? 'page changed before save', current }
    }
    return { kind: 'error', error: r.error }
  }
  const parsed = parseJson<{ page?: Record<string, any>; body_etag?: string }>(r.text)
  return { kind: 'saved', page: parsed?.page ?? {}, bodyEtag: parsed?.body_etag ?? parsed?.page?.body_etag }
}

/** The page fields a `conflict` result reports about the current version. */
export function conflictView(current: Record<string, any>): Record<string, unknown> {
  return {
    source: current.source_id,
    slug: current.slug,
    body_etag: current.body_etag,
    updated_at: current.updated_at,
    environment: current.environment,
    status: current.status,
    authority: current.authority,
  }
}

export function managedMarkdown(body: string, frontmatter: Record<string, unknown>): string {
  const lines = Object.entries(frontmatter)
    .filter(([, value]) => value !== undefined && value !== null && value !== '' && (!Array.isArray(value) || value.length > 0))
    .map(([key, value]) => `${key}: ${JSON.stringify(value)}`)
  return `---\n${lines.join('\n')}\n---\n\n${body}`
}

export function parseJson<T>(text: string): T | undefined {
  try { return JSON.parse(text) as T } catch { return undefined }
}
