/**
 * Input trust of one FORGEJO_EVENTS message: the bridge signature and the subject binding.
 *
 * The bridge signs every forgejo.event.v1 envelope with ed25519 over the canonical JSON of every
 * field except `sig`; `sig.kid` is `<publisher>:<first 12 hex of sha256(public key)>` (brain
 * `alloyium-dev:a2a/coder-guides/forgejo-event-v1-envelope`, section 3). The subject binds the
 * transport to the body: it must equal the subject the bridge builds from the repository, the PR
 * number and the event type (section 2).
 *
 * This module repeats the three bridge rules (canonical JSON, key id, subject) without the bridge's
 * imports, so the consumer image stays small. `tests/forgejo_event_trust.test.ts` checks each one
 * against `forgejo_event_envelope.ts`, so the two cannot drift.
 *
 * Every check returns a reason code and never throws.
 */
import { createHash } from 'node:crypto'
import { subjectToken } from '../taskboard/taskboard_event_core.ts'

/** Signature algorithm of forgejo.event.v1 (protocol value). */
export const SIG_ALG = 'ed25519'
/** Hex characters of the public key hash in a key id (protocol width of `signingKid`). */
const KID_HASH_HEX = 12
/** Raw length of an ed25519 public key (algorithm constant). */
const ED25519_PUB_BYTES = 32

/** The trust settings: the bridge publisher id and its accepted public keys (base64). */
export type TrustSettings = { publisher: string, publicKeys: readonly string[] }

/** Accepted verification keys by key id. */
export type Signers = ReadonlyMap<string, CryptoKey>

/** Canonical JSON: object keys sorted at every level (the bridge's `canonicalJson`). */
export function canonicalJson(value: unknown): string {
  if (value === null || typeof value !== 'object') return JSON.stringify(value)
  if (Array.isArray(value)) return `[${value.map(canonicalJson).join(',')}]`
  const record = value as Record<string, unknown>
  return `{${Object.keys(record).sort().map((key) => `${JSON.stringify(key)}:${canonicalJson(record[key])}`).join(',')}}`
}

/** Key id of a public key: `<publisher>:<first 12 hex of sha256(key)>` (the bridge's `signingKid`). */
export function signingKid(publisher: string, pub: Uint8Array): string {
  return `${publisher}:${createHash('sha256').update(pub).digest('hex').slice(0, KID_HASH_HEX)}`
}

/**
 * The subject the bridge publishes a PR or review event on (the bridge's `forgejoEventSubject`
 * for object `pr:<n>`), under a configured subject prefix.
 */
export function prEventSubject(prefix: string, repoFullName: string, pr: number, eventType: string): string {
  const slash = repoFullName.indexOf('/')
  const owner = repoFullName.slice(0, slash)
  const name = repoFullName.slice(slash + 1)
  const tokens = eventType.split('.').map((part) => subjectToken(part))
  const base = `${prefix}.${subjectToken(owner)}.${subjectToken(name)}.pr.${subjectToken(String(pr))}`
  return tokens[0] === 'pr' ? `${base}.${tokens.slice(1).join('.')}` : `${base}.${tokens.join('.')}`
}

/**
 * Import the accepted public keys. A key that does not import is left out, so one bad key never
 * stops verification with the others; the settings schema already refuses a key that is not 32 bytes.
 */
export async function trustedSigners(trust: TrustSettings): Promise<Map<string, CryptoKey>> {
  const signers = new Map<string, CryptoKey>()
  for (const text of trust.publicKeys) {
    const raw = new Uint8Array(Buffer.from(text, 'base64'))
    if (raw.length !== ED25519_PUB_BYTES) continue
    try {
      signers.set(signingKid(trust.publisher, raw), await crypto.subtle.importKey('raw', raw, { name: 'Ed25519' }, false, ['verify']))
    } catch {
      // Not a usable key: left out.
    }
  }
  return signers
}

/** Caches the imported keys of the trust settings in force; new settings import again. */
export class SignerCache {
  private key = ''
  private value: Promise<Map<string, CryptoKey>> = Promise.resolve(new Map())

  /** The signers of `trust`. */
  get(trust: TrustSettings): Promise<Map<string, CryptoKey>> {
    const key = JSON.stringify([trust.publisher, trust.publicKeys])
    if (key !== this.key) {
      this.key = key
      this.value = trustedSigners(trust)
    }
    return this.value
  }
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === 'object' && !Array.isArray(value)
}

/**
 * Why the signature of an envelope is not trusted, or null when a trusted key verifies it.
 *
 * Returns:
 *   `signature_missing`, `signature_invalid`, `signature_kid_unknown`, or null.
 */
export async function signatureProblem(envelope: Record<string, unknown>, signers: Signers): Promise<string | null> {
  const sig = envelope.sig
  if (sig === undefined || sig === null) return 'signature_missing'
  if (!isRecord(sig) || sig.alg !== SIG_ALG || typeof sig.kid !== 'string' || typeof sig.value !== 'string') return 'signature_invalid'
  const key = signers.get(sig.kid)
  if (key === undefined) return 'signature_kid_unknown'
  try {
    const { sig: _sig, ...unsigned } = envelope
    const ok = await crypto.subtle.verify({ name: 'Ed25519' }, key, Buffer.from(sig.value, 'base64url'), new TextEncoder().encode(canonicalJson(unsigned)))
    return ok ? null : 'signature_invalid'
  } catch {
    return 'signature_invalid'
  }
}
