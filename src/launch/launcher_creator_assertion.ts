import { createHash, randomBytes } from 'node:crypto'
import { lstat, readFile } from 'node:fs/promises'
import { join } from 'node:path'
import { canonicalJson } from '../runtime/runtime_config_plane.ts'

export const LAUNCH_CREATOR_ASSERTION_SCHEMA = 'alloyium.launcher.creator-assertion.v1' as const

export type LaunchCreatorAssertion = {
  schema: typeof LAUNCH_CREATOR_ASSERTION_SCHEMA
  principal_id: string
  nonce: string
  issued_at: string
  expires_at: string
  request_sha256: string
  signature: string
}

export interface LaunchCreatorVerifier {
  verify(principalId: string, canonicalPayload: string, signature: string): Promise<boolean>
}

/**
 * Verify launcher identities from a provisioning-owned public-key directory.
 * Ordinary peers receive only their own seed and cannot replace this registry.
 */
export class FileLaunchCreatorVerifier implements LaunchCreatorVerifier {
  private readonly cache = new Map<string, { mtimeMs: number; key: CryptoKey }>()

  constructor(private readonly publicKeyDir: string) {}

  async verify(principalId: string, canonicalPayload: string, signature: string): Promise<boolean> {
    if (!/^[a-z0-9-]{1,64}$/.test(principalId)) return false
    try {
      const path = join(this.publicKeyDir, `${principalId}.pub`)
      const info = await lstat(path)
      if (!info.isFile() || info.isSymbolicLink()) return false
      let cached = this.cache.get(principalId)
      if (!cached || cached.mtimeMs !== info.mtimeMs) {
        const encoded = (await readFile(path, 'utf8')).trim()
        const raw = Buffer.from(encoded, 'base64')
        if (raw.length !== 32 || raw.toString('base64') !== encoded) return false
        cached = {
          mtimeMs: info.mtimeMs,
          key: await crypto.subtle.importKey('raw', raw, { name: 'Ed25519' }, false, ['verify']),
        }
        this.cache.set(principalId, cached)
      }
      const bytes = Buffer.from(signature, 'base64')
      return bytes.length === 64 && await crypto.subtle.verify(
        'Ed25519',
        cached.key,
        bytes,
        new TextEncoder().encode(canonicalPayload),
      )
    } catch {
      return false
    }
  }
}

export function launchRequestPayloadSha256(input: Record<string, unknown>): string {
  const { creator_assertion: _assertion, ...unsigned } = input
  const transported = JSON.parse(JSON.stringify(unsigned))
  return createHash('sha256').update(canonicalJson(transported)).digest('hex')
}

export function canonicalLaunchCreatorAssertion(assertion: Omit<LaunchCreatorAssertion, 'signature'>): string {
  return canonicalJson({ domain: 'alloyium.launcher.creator-assertion:v1', ...assertion })
}

export async function createLaunchCreatorAssertion(
  payload: Record<string, unknown>,
  options: {
    principalId: string
    sign: (canonical: string) => Promise<string>
    nowMs?: () => number
    maxAgeMs?: number
    nonce?: () => string
  },
): Promise<LaunchCreatorAssertion | null> {
  if (!/^[a-z0-9-]{1,64}$/.test(options.principalId)) return null
  const maxAgeMs = positiveInteger(options.maxAgeMs, 30_000)
  const issuedAt = (options.nowMs ?? Date.now)()
  const unsigned: Omit<LaunchCreatorAssertion, 'signature'> = {
    schema: LAUNCH_CREATOR_ASSERTION_SCHEMA,
    principal_id: options.principalId,
    nonce: (options.nonce ?? (() => randomBytes(16).toString('base64url')))(),
    issued_at: new Date(issuedAt).toISOString(),
    expires_at: new Date(issuedAt + maxAgeMs).toISOString(),
    request_sha256: launchRequestPayloadSha256(payload),
  }
  if (!/^[A-Za-z0-9_-]{22,128}$/.test(unsigned.nonce)) return null
  const signature = normalizedEd25519Signature(await options.sign(canonicalLaunchCreatorAssertion(unsigned)))
  return signature ? { ...unsigned, signature } : null
}

export async function createFileLaunchCreatorAssertion(
  payload: Record<string, unknown>,
  options: {
    principalId: string
    signingKeyPath: string
    nowMs?: () => number
    maxAgeMs?: number
    nonce?: () => string
  },
): Promise<LaunchCreatorAssertion | null> {
  let privateKey: CryptoKey
  try {
    const seed = parseEd25519Seed(await readFile(options.signingKeyPath))
    const prefix = Buffer.from('302e020100300506032b657004220420', 'hex')
    privateKey = await crypto.subtle.importKey('pkcs8', Buffer.concat([prefix, seed]), { name: 'Ed25519' }, false, ['sign'])
  } catch {
    return null
  }
  return createLaunchCreatorAssertion(payload, {
    ...options,
    sign: async (canonical) => Buffer.from(await crypto.subtle.sign('Ed25519', privateKey, new TextEncoder().encode(canonical))).toString('base64url'),
  })
}

export function parseLaunchCreatorAssertion(value: unknown): LaunchCreatorAssertion | null {
  if (!value || typeof value !== 'object' || Array.isArray(value)) return null
  const assertion = value as LaunchCreatorAssertion
  if (assertion.schema !== LAUNCH_CREATOR_ASSERTION_SCHEMA) return null
  if (!/^[a-z0-9-]{1,64}$/.test(assertion.principal_id ?? '')) return null
  if (!/^[A-Za-z0-9_-]{22,128}$/.test(assertion.nonce ?? '')) return null
  if (!/^[a-f0-9]{64}$/.test(assertion.request_sha256 ?? '')) return null
  if (!/^[A-Za-z0-9_-]{86}$/.test(assertion.signature ?? '')) return null
  if (![assertion.issued_at, assertion.expires_at].every((value) => typeof value === 'string' && Number.isFinite(Date.parse(value)))) return null
  return assertion
}

export function decodeBase64Url(value: string): Uint8Array | null {
  if (!/^[A-Za-z0-9_-]+$/.test(value)) return null
  try {
    const normalized = value.replace(/-/g, '+').replace(/_/g, '/') + '='.repeat((4 - value.length % 4) % 4)
    return Buffer.from(normalized, 'base64')
  } catch {
    return null
  }
}

function parseEd25519Seed(value: Uint8Array): Uint8Array {
  if (value.length === 32) return new Uint8Array(value)
  const encoded = Buffer.from(value).toString('utf8').trim()
  if (/^[a-f0-9]{64}$/i.test(encoded)) return Buffer.from(encoded, 'hex')
  const seed = Buffer.from(encoded, 'base64')
  if (seed.length !== 32) throw new Error('a2a_signing_seed_invalid')
  return seed
}

function normalizedEd25519Signature(value: string): string | null {
  const trimmed = value.trim()
  if (/^[A-Za-z0-9_-]{86}$/.test(trimmed)) return trimmed
  try {
    const bytes = Buffer.from(trimmed, 'base64')
    return bytes.length === 64 ? bytes.toString('base64url') : null
  } catch {
    return null
  }
}

function positiveInteger(value: number | undefined, fallback: number): number {
  return Number.isInteger(value) && Number(value) > 0 && Number(value) <= 2_147_483_647 ? Number(value) : fallback
}
