// The `forgejo.event.v1` envelope: content-key event id,
// subject, size bound, and the ed25519 signature over the canonical JSON of the envelope.
import { createHash } from 'node:crypto'
import { importEd25519Pub, importEd25519Seed, signCanonical, verifyCanonical } from '../../src/transport/a2a-channel.ts'
import { subjectToken } from '../../src/taskboard/taskboard_event_core.ts'

export function canonicalJson(value: unknown): string {
  if (value === null || typeof value !== 'object') return JSON.stringify(value)
  if (Array.isArray(value)) return `[${value.map(canonicalJson).join(',')}]`
  const record = value as Record<string, unknown>
  return `{${Object.keys(record).sort().map((key) => `${JSON.stringify(key)}:${canonicalJson(record[key])}`).join(',')}}`
}

// Schema and subject names are the published event contract (design 3.5, 3.6). A changed meaning
// makes a v2 schema and a v2 subject; these are protocol names, not tunables.
export const FORGEJO_EVENT_SCHEMA = 'forgejo.event.v1'
export const FORGEJO_EVENT_SUBJECT_PREFIX = 'forgejo.v1'
export const FORGEJO_EVENT_SUBJECTS = `${FORGEJO_EVENT_SUBJECT_PREFIX}.>`
export const FORGEJO_EVENT_STREAM = 'FORGEJO_EVENTS'
export const FORGEJO_EVENT_SIG_ALG = 'ed25519'
// Event id = first 32 hex characters of the content hash (design 3.4).
const EVENT_ID_HEX_CHARS = 32

export type EventVia = 'webhook' | 'sweep' | 'watch' | 'resync'

export type PrBlock = {
  number: number
  state: string
  draft: boolean
  merged: boolean
  author: string | null
  base_ref: string
  base_sha: string | null
  head_ref: string
  head_sha: string
  merge_commit_sha: string | null
  labels: string[]
}

export type ReviewBlock = {
  id: number
  state: 'APPROVED' | 'REQUEST_CHANGES' | 'COMMENT'
  reviewer: string | null
  commit_id: string | null
  official: boolean
  stale: boolean
  dismissed: boolean
}

export type RefBlock = { ref: string; ref_type: 'branch' | 'tag'; sha: string | null; before: string | null }
export type ReleaseBlock = { id: number; tag: string; draft: boolean; prerelease: boolean }

/** One observed change, before it becomes an envelope. */
export type EventSpec = {
  kind: string
  discriminator: string
  occurredAt: string
  pr?: PrBlock
  review?: ReviewBlock
  ref?: RefBlock
  release?: ReleaseBlock
}

export type EnvelopeContext = {
  repo: { id: number; full_name: string }
  owner: string
  name: string
  object: string
  observedAt: string
  instance: string
  via: EventVia
  delivery: string | null
  publisher: string
}

export type ForgejoEventSignature = { alg: typeof FORGEJO_EVENT_SIG_ALG; kid: string; value: string }

export type ForgejoEventEnvelope = {
  schema: typeof FORGEJO_EVENT_SCHEMA
  event_id: string
  event_type: string
  occurred_at: string
  observed_at: string
  source: { system: 'forgejo'; instance: string; via: EventVia; delivery: string | null; publisher: string }
  repo: { id: number; full_name: string }
  pr: PrBlock | null
  review: ReviewBlock | null
  ci: null
  ref: RefBlock | null
  release?: ReleaseBlock
  sig?: ForgejoEventSignature
}

/** UTC ISO 8601 with `Z` and whole seconds (design 3.5). Forgejo answers in local time with an offset. */
export function isoUtc(value: unknown): string | null {
  if (typeof value !== 'string' && typeof value !== 'number') return null
  const ms = typeof value === 'number' ? value : Date.parse(value)
  if (!Number.isFinite(ms)) return null
  return new Date(ms).toISOString().replace(/\.\d{3}Z$/, 'Z')
}

/** Content key (design 3.4): the webhook path and the reconciler compute the same id for the same fact. */
export function forgejoEventId(repoId: number, object: string, kind: string, discriminator: string): string {
  return createHash('sha256').update(`forgejo|${repoId}|${object}|${kind}|${discriminator}`).digest('hex').slice(0, EVENT_ID_HEX_CHARS)
}

/** Short stable hash of a value, for the `new value hash` discriminators. */
export function valueHash(value: unknown): string {
  return createHash('sha256').update(canonicalJson(value)).digest('hex').slice(0, EVENT_ID_HEX_CHARS)
}

/**
 * Subject from the catalog (design 3.6). Owner and repository become subject tokens with the
 * taskboard bridge rule; a branch name is never part of a subject.
 */
export function forgejoEventSubject(owner: string, name: string, object: string, kind: string): string {
  const base = `${FORGEJO_EVENT_SUBJECT_PREFIX}.${subjectToken(owner)}.${subjectToken(name)}`
  const tokens = kind.split('.').map((part) => subjectToken(part))
  const pr = () => `${base}.pr.${subjectToken(object.slice('pr:'.length))}`
  if (tokens[0] === 'pr') return `${pr()}.${tokens.slice(1).join('.')}`
  if (tokens[0] === 'review') return `${pr()}.${tokens.join('.')}`
  return `${base}.${tokens.join('.')}`
}

export function buildEnvelope(ctx: EnvelopeContext, spec: EventSpec): ForgejoEventEnvelope {
  const envelope: ForgejoEventEnvelope = {
    schema: FORGEJO_EVENT_SCHEMA,
    event_id: forgejoEventId(ctx.repo.id, ctx.object, spec.kind, spec.discriminator),
    event_type: spec.kind,
    occurred_at: spec.occurredAt,
    observed_at: ctx.observedAt,
    source: { system: 'forgejo', instance: ctx.instance, via: ctx.via, delivery: ctx.delivery, publisher: ctx.publisher },
    repo: { id: ctx.repo.id, full_name: ctx.repo.full_name },
    pr: spec.pr ?? null,
    review: spec.review ?? null,
    ci: null,
    ref: spec.ref ?? null,
  }
  if (spec.release) envelope.release = spec.release
  return envelope
}

export function unsignedEnvelope(envelope: ForgejoEventEnvelope): Omit<ForgejoEventEnvelope, 'sig'> {
  const { sig: _sig, ...rest } = envelope
  return rest
}

export function canonicalEnvelope(envelope: ForgejoEventEnvelope): string {
  return canonicalJson(unsignedEnvelope(envelope))
}

export function encodeEnvelope(envelope: ForgejoEventEnvelope): Uint8Array {
  return new TextEncoder().encode(JSON.stringify(envelope))
}

const toBase64Url = (b64: string): string => b64.replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, '')
const fromBase64Url = (value: string): string => {
  const b64 = value.replace(/-/g, '+').replace(/_/g, '/')
  return b64 + '='.repeat((4 - (b64.length % 4)) % 4)
}

export type EnvelopeSigner = { publisher: string; kid: string; sign: (canon: string) => Promise<string> }

/** Accept the seed forms the fleet writes: raw 32 bytes, base64 text (onboard.ts) or hex text. */
export function parseEd25519Seed(bytes: Uint8Array): Uint8Array {
  if (bytes.length === 32) return new Uint8Array(bytes)
  const text = new TextDecoder().decode(bytes).trim()
  if (/^[0-9a-fA-F]{64}$/.test(text)) return new Uint8Array(Buffer.from(text, 'hex'))
  return new Uint8Array(Buffer.from(text, 'base64'))
}

export function parseEd25519Pub(bytes: Uint8Array): Uint8Array {
  return parseEd25519Seed(bytes)
}

/** Key id: publisher plus a short hash of the public key, so a verifier can pick the trust entry. */
export function signingKid(publisher: string, pub: Uint8Array): string {
  return `${publisher}:${createHash('sha256').update(pub).digest('hex').slice(0, 12)}`
}

/**
 * Build a signer from the identity seed and its public key. The pair is checked with one probe
 * signature, so a seed and a public key from two identities never sign events.
 */
export async function createEnvelopeSigner(publisher: string, seedBytes: Uint8Array, pubBytes: Uint8Array): Promise<EnvelopeSigner> {
  const key = await importEd25519Seed(parseEd25519Seed(seedBytes))
  const pub = parseEd25519Pub(pubBytes)
  const probe = `${FORGEJO_EVENT_SCHEMA}|key-pair-check|${publisher}`
  const probeSig = await signCanonical('ed25519', key, probe)
  if (!(await verifyCanonical('ed25519', await importEd25519Pub(pub), probe, probeSig))) throw new Error('signing_key_pair_mismatch')
  return { publisher, kid: signingKid(publisher, pub), sign: async (canon) => toBase64Url(await signCanonical('ed25519', key, canon)) }
}

export async function signEnvelope(envelope: ForgejoEventEnvelope, signer: EnvelopeSigner): Promise<ForgejoEventEnvelope> {
  const value = await signer.sign(canonicalEnvelope(envelope))
  return { ...unsignedEnvelope(envelope), sig: { alg: FORGEJO_EVENT_SIG_ALG, kid: signer.kid, value } }
}

/** True when the envelope carries an ed25519 signature that the public key verifies. */
export async function verifyEnvelope(envelope: ForgejoEventEnvelope, pub: Uint8Array): Promise<boolean> {
  if (!envelope.sig || envelope.sig.alg !== FORGEJO_EVENT_SIG_ALG || typeof envelope.sig.value !== 'string') return false
  let key: CryptoKey
  try { key = await importEd25519Pub(pub) } catch { return false }
  return verifyCanonical('ed25519', key, canonicalEnvelope(envelope), fromBase64Url(envelope.sig.value))
}
