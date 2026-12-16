// Forgejo webhook intake rules (ticket 13658, design 3.2 and 3.3): signature, delivery id, bounded
// body, and the reduction of a delivery to a hint. A hint names the repository and the object only;
// the event content always comes from the Forgejo API later (design 3.1).
import { createHmac, timingSafeEqual } from 'node:crypto'

// Header names are the Forgejo 11 delivery protocol (services/webhook/shared/payloader.go); they are
// protocol field names, not tunables. The hex form is sent under three names with one value.
export const HEX_SIGNATURE_HEADERS = ['x-forgejo-signature', 'x-gitea-signature', 'x-gogs-signature'] as const
export const HUB_SIGNATURE_256_HEADER = 'x-hub-signature-256'
export const DELIVERY_HEADERS = ['x-forgejo-delivery', 'x-gitea-delivery'] as const
export const EVENT_TYPE_HEADERS = ['x-forgejo-event-type', 'x-gitea-event-type'] as const
export const EVENT_HEADERS = ['x-forgejo-event', 'x-gitea-event'] as const

const HEX_SHA256_RE = /^[0-9a-f]{64}$/
const HUB_PREFIX = 'sha256='
const UUID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i

export type SignatureRead = { ok: true; hex: string } | { ok: false; reason: 'missing_signature' | 'bad_signature_format' }

function firstHeader(headers: Headers, names: readonly string[]): string | null {
  for (const name of names) {
    const value = headers.get(name)?.trim()
    if (value) return value
  }
  return null
}

/** Read the HMAC from the hex headers or, when they are absent, from `X-Hub-Signature-256`. */
export function readSignature(headers: Headers): SignatureRead {
  const hex = firstHeader(headers, HEX_SIGNATURE_HEADERS)
  if (hex) return HEX_SHA256_RE.test(hex.toLowerCase()) ? { ok: true, hex: hex.toLowerCase() } : { ok: false, reason: 'bad_signature_format' }
  const hub = headers.get(HUB_SIGNATURE_256_HEADER)?.trim()
  if (!hub) return { ok: false, reason: 'missing_signature' }
  const value = hub.toLowerCase()
  if (!value.startsWith(HUB_PREFIX) || !HEX_SHA256_RE.test(value.slice(HUB_PREFIX.length))) return { ok: false, reason: 'bad_signature_format' }
  return { ok: true, hex: value.slice(HUB_PREFIX.length) }
}

export function computeForgejoSignature(secret: Uint8Array | string, rawBody: Uint8Array | string): string {
  return createHmac('sha256', secret).update(rawBody).digest('hex')
}

/**
 * Compare the received HMAC with the HMAC of each configured secret (`current`, then `next`, design
 * 3.2) in constant time. Every secret is checked, so the time does not tell which one matched.
 */
export function signatureMatches(rawBody: Uint8Array, signatureHex: string, secrets: Uint8Array[]): boolean {
  const got = Buffer.from(signatureHex, 'hex')
  let matched = false
  for (const secret of secrets) {
    const want = createHmac('sha256', secret).update(rawBody).digest()
    if (got.length === want.length && timingSafeEqual(got, want)) matched = true
  }
  return matched
}

export function readDeliveryId(headers: Headers): string | null {
  const value = firstHeader(headers, DELIVERY_HEADERS)
  return value && UUID_RE.test(value) ? value.toLowerCase() : null
}

export type EventHeaders = { event: string; eventType: string }

/** The fine type (`X-Forgejo-Event-Type`) with the coarse name as a fallback. */
export function readEventHeaders(headers: Headers): EventHeaders | null {
  const eventType = firstHeader(headers, EVENT_TYPE_HEADERS)
  const event = firstHeader(headers, EVENT_HEADERS)
  const fine = (eventType ?? event)?.toLowerCase() ?? null
  if (!fine || !/^[a-z_]{1,64}$/.test(fine)) return null
  return { event: (event ?? fine).toLowerCase(), eventType: fine }
}

export type BodyRead = { ok: true; body: Uint8Array } | { ok: false; status: 408 | 413 | 400; reason: 'body_timeout' | 'body_too_large' | 'body_unreadable' }

function declaredLength(req: Request): number | null {
  const raw = req.headers.get('content-length')
  if (raw == null || !/^\d+$/.test(raw.trim())) return null
  return Number(raw.trim())
}

function concat(chunks: Uint8Array[], total: number): Uint8Array {
  const out = new Uint8Array(total)
  let offset = 0
  for (const chunk of chunks) { out.set(chunk, offset); offset += chunk.byteLength }
  return out
}

async function readChunks(reader: ReadableStreamDefaultReader<Uint8Array>, maxBytes: number): Promise<BodyRead> {
  const chunks: Uint8Array[] = []
  let total = 0
  for (;;) {
    const { done, value } = await reader.read()
    if (done) return { ok: true, body: concat(chunks, total) }
    total += value.byteLength
    if (total > maxBytes) return { ok: false, status: 413, reason: 'body_too_large' }
    chunks.push(value)
  }
}

/**
 * Read a request body with a byte cap and a deadline. The declared length is checked before any
 * read; the streamed length is checked again, because a chunked body declares none.
 */
export async function readBoundedBody(req: Request, maxBytes: number, timeoutMs: number): Promise<BodyRead> {
  const declared = declaredLength(req)
  if (declared != null && declared > maxBytes) return { ok: false, status: 413, reason: 'body_too_large' }
  if (!req.body) return { ok: true, body: new Uint8Array(0) }
  const reader = req.body.getReader()
  let timer: ReturnType<typeof setTimeout> | undefined
  const deadline = new Promise<BodyRead>((resolve) => {
    timer = setTimeout(() => resolve({ ok: false, status: 408, reason: 'body_timeout' }), timeoutMs)
  })
  try {
    const result = await Promise.race([readChunks(reader, maxBytes), deadline])
    if (!result.ok) await reader.cancel().catch(() => {})
    return result
  } catch {
    return { ok: false, status: 400, reason: 'body_unreadable' }
  } finally {
    clearTimeout(timer)
  }
}

export type HintKind = 'pr' | 'push' | 'create' | 'delete' | 'release'
export type HintRepo = { id: number; owner: string; name: string; fullName: string }
export type Hint = {
  kind: HintKind
  repo: HintRepo
  /** Object key used by the spool, the observed state and the event id: `pr:<n>`, `ref:<full ref>`, `release:<id>`. */
  object: string
  number?: number
  ref?: string
  refType?: 'branch' | 'tag'
  releaseId?: number
}

// Fine event types of Forgejo 11 (modules/webhook/type.go) that name a pull request. Any of them
// is a hint for the same object; the API read decides what changed.
const PULL_REQUEST_TYPES = new Set([
  'pull_request',
  'pull_request_sync',
  'pull_request_label',
  'pull_request_assign',
  'pull_request_milestone',
  'pull_request_review_approved',
  'pull_request_review_rejected',
  'pull_request_review_comment',
  'pull_request_review_request',
])
const REF_TYPES = new Set(['push', 'create', 'delete'])

export type Classification =
  | { ok: true; hint: Hint }
  | { ok: false; reason: 'unknown_event_type' | 'malformed_payload' }

function record(value: unknown): Record<string, unknown> | null {
  return typeof value === 'object' && value !== null && !Array.isArray(value) ? value as Record<string, unknown> : null
}

function positiveInt(value: unknown): number | null {
  return typeof value === 'number' && Number.isSafeInteger(value) && value > 0 ? value : null
}

// Forgejo name rules (user and repository name validation): an owner starts with a letter or a digit;
// both names use letters, digits, '-', '_' and '.'; no name holds '..'; a repository is never '.' or '-'.
// A name outside these rules can only come from a forged delivery, and a dot segment would change the
// API path that receives the bridge token.
const OWNER_NAME_RE = /^[A-Za-z0-9][A-Za-z0-9_.-]{0,99}$/
const REPO_NAME_RE = /^[A-Za-z0-9_.-]{1,100}$/

export function validOwnerName(value: string): boolean {
  return OWNER_NAME_RE.test(value) && !value.includes('..')
}

export function validRepoName(value: string): boolean {
  return REPO_NAME_RE.test(value) && !value.includes('..') && value !== '.' && value !== '-'
}

export function readRepo(payload: Record<string, unknown>): HintRepo | null {
  const repo = record(payload.repository)
  const id = positiveInt(repo?.id)
  const fullName = typeof repo?.full_name === 'string' ? repo.full_name : ''
  const [owner, name, extra] = fullName.split('/')
  if (!id || extra !== undefined || !owner || !name || !validOwnerName(owner) || !validRepoName(name)) return null
  return { id, owner, name, fullName: `${owner}/${name}` }
}

function pullNumber(payload: Record<string, unknown>): number | null {
  return positiveInt(record(payload.pull_request)?.number) ?? positiveInt(payload.number)
}

const REF_NAME_RE = /^[^\s\x00-\x1f\x7f~^:?*[\\]{1,255}$/

/** Git ref rules that matter for an API path: no empty component, no component that starts with '.', no '.lock' end. */
function safeRefComponents(ref: string): boolean {
  return ref.split('/').every((part) => part.length > 0 && !part.startsWith('.') && !part.endsWith('.lock'))
}

/** A full ref name. Forgejo 11 sends full names for create and delete; a short branch name is expanded. */
export function fullRefName(ref: unknown, refType: unknown): string | null {
  if (typeof ref !== 'string' || !REF_NAME_RE.test(ref) || ref.includes('..') || !safeRefComponents(ref)) return null
  if (ref.startsWith('refs/')) return ref
  if (refType === 'tag') return `refs/tags/${ref}`
  if (refType === 'branch' || refType === undefined) return `refs/heads/${ref}`
  return null
}

export function refTypeOf(fullRef: string): 'branch' | 'tag' | null {
  if (fullRef.startsWith('refs/heads/')) return 'branch'
  if (fullRef.startsWith('refs/tags/')) return 'tag'
  return null
}

function pullHint(repo: HintRepo, payload: Record<string, unknown>): Classification {
  const number = pullNumber(payload)
  if (!number) return { ok: false, reason: 'malformed_payload' }
  return { ok: true, hint: { kind: 'pr', repo, object: `pr:${number}`, number } }
}

function refHint(kind: 'push' | 'create' | 'delete', repo: HintRepo, payload: Record<string, unknown>): Classification {
  const ref = fullRefName(payload.ref, payload.ref_type)
  const refType = ref ? refTypeOf(ref) : null
  if (!ref || !refType) return { ok: false, reason: 'malformed_payload' }
  return { ok: true, hint: { kind, repo, object: `ref:${ref}`, ref, refType } }
}

function releaseHint(repo: HintRepo, payload: Record<string, unknown>): Classification {
  const releaseId = positiveInt(record(payload.release)?.id)
  if (!releaseId) return { ok: false, reason: 'malformed_payload' }
  return { ok: true, hint: { kind: 'release', repo, object: `release:${releaseId}`, releaseId } }
}

/** Reduce a verified delivery to a hint. An unknown type or a payload without the needed ids is refused. */
export function classifyDelivery(eventType: string, payload: unknown): Classification {
  const isPull = PULL_REQUEST_TYPES.has(eventType)
  if (!isPull && !REF_TYPES.has(eventType) && eventType !== 'release') return { ok: false, reason: 'unknown_event_type' }
  const body = record(payload)
  const repo = body ? readRepo(body) : null
  if (!body || !repo) return { ok: false, reason: 'malformed_payload' }
  if (isPull) return pullHint(repo, body)
  if (eventType === 'release') return releaseHint(repo, body)
  return refHint(eventType as 'push' | 'create' | 'delete', repo, body)
}

export type RepoFilter = { observeOrgs: string[]; repoAllow: string[]; repoDeny: string[] }

function matchesRepoPattern(fullName: string, owner: string, pattern: string): boolean {
  return pattern.endsWith('/*') ? pattern.slice(0, -2) === owner : pattern === fullName
}

/**
 * Observe a repository when its owner is in `sdlc.observe_orgs` or the repository is in the allow
 * list, and it is not in the deny list. The deny list wins. Names compare without case, as Forgejo does.
 */
export function repoObserved(repo: Pick<HintRepo, 'owner' | 'fullName'>, filter: RepoFilter): boolean {
  const owner = repo.owner.toLowerCase()
  const fullName = repo.fullName.toLowerCase()
  if (filter.repoDeny.some((pattern) => matchesRepoPattern(fullName, owner, pattern))) return false
  if (filter.observeOrgs.includes(owner)) return true
  return filter.repoAllow.some((pattern) => matchesRepoPattern(fullName, owner, pattern))
}
