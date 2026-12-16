import { readFile } from 'node:fs/promises'
import { readFileSync } from 'node:fs'
import { deploymentContractRequired } from '../../deployment_contract.ts'
import { DEFAULT_CRYPTO_HOLD_TIMEOUT_MS, MAXIMUM_CRYPTO_HOLD_TIMEOUT_MS, MINIMUM_CRYPTO_HOLD_TIMEOUT_MS, validateEventLoopHoldDeadline } from './event_loop_hold.ts'
import {
  Ed25519ProjectionSigner,
  Ed25519ProjectionVerifier,
  type RuntimeConfigProjectionSigner,
  type RuntimeConfigProjectionVerifier,
} from './runtime_config_projection.ts'

export const RUNTIME_CONFIG_TRUST_SCHEMA = 'alloyium.runtime-config.trust.v1' as const

type RuntimeConfigTrustDocument = {
  schema: typeof RUNTIME_CONFIG_TRUST_SCHEMA
  projection_writers: Record<string, string>
  admin_issuers: Record<string, string>
  admin_max_clock_skew_ms: number
  // Optional config-store namespace bootstrap for an isolated local bus. This
  // does not declare membership in the managed dev/prod deployment contract.
  runtime_config_deployment_id?: string
}

/** Select the store namespace without making an isolated bus a managed LAN peer. */
export function runtimeConfigDeploymentId(env: Record<string, string | undefined> = process.env): string | undefined {
  const deploymentId = env.ALLOYIUM_DEPLOYMENT_ID?.trim()
  if (deploymentId) return deploymentId
  // A declared managed consumer must still supply its complete fleet identity.
  if (deploymentContractRequired(env)) return undefined
  const path = env.RUNTIME_CONFIG_TRUST_FILE?.trim()
  if (!path) return undefined
  try {
    const value = JSON.parse(readFileSync(path, 'utf8')) as RuntimeConfigTrustDocument
    const localScope = value.runtime_config_deployment_id
    // Same identifier grammar as signed projection namespaces: a protocol invariant.
    return value.schema === RUNTIME_CONFIG_TRUST_SCHEMA && typeof localScope === 'string'
      && /^[a-z0-9][a-z0-9._-]{0,127}$/.test(localScope) ? localScope : undefined
  } catch {
    return undefined
  }
}

/**
 * Read the `RUNTIME_CONFIG_CRYPTO_HOLD_TIMEOUT_MS` bootstrap setting: the deadline in milliseconds
 * for one Ed25519 sign or verify (ticket 12623, see event_loop_hold.ts).
 *
 * This is a bootstrap value, like the trust file path: the signer and verifier must exist before
 * the live configuration can be read and checked, so the live plane cannot supply it. Unset, it is
 * `DEFAULT_CRYPTO_HOLD_TIMEOUT_MS` (1000 ms). A set value must be a whole number from
 * `MINIMUM_CRYPTO_HOLD_TIMEOUT_MS` (300 ms) to `MAXIMUM_CRYPTO_HOLD_TIMEOUT_MS` (1666 ms), written as
 * decimal digits only. Any other value, also an empty one or a value outside that range, is refused with
 * `runtime_config_crypto_hold_timeout_invalid`; there is no silent fallback and no clamp. One code
 * covers every refusal, like the other range checks of this module: the operator action is the same
 * (set a value in the documented range), and the code is already in the closed error list.
 */
export function runtimeConfigCryptoHoldTimeoutMs(env: Record<string, string | undefined> = process.env): number {
  const raw = env.RUNTIME_CONFIG_CRYPTO_HOLD_TIMEOUT_MS
  if (raw === undefined) return DEFAULT_CRYPTO_HOLD_TIMEOUT_MS
  const value = /^[1-9][0-9]*$/.test(raw) ? Number(raw) : Number.NaN
  if (!Number.isSafeInteger(value) || value < MINIMUM_CRYPTO_HOLD_TIMEOUT_MS || value > MAXIMUM_CRYPTO_HOLD_TIMEOUT_MS) {
    throw new Error('runtime_config_crypto_hold_timeout_invalid')
  }
  return value
}

export class FileRuntimeConfigProjectionVerifier implements RuntimeConfigProjectionVerifier {
  private cached: { raw: string; verifier: RuntimeConfigProjectionVerifier } | null = null

  constructor(
    private readonly path: string,
    private readonly section: 'projection_writers' | 'admin_issuers',
    private readonly cryptoHoldTimeoutMs = runtimeConfigCryptoHoldTimeoutMs(),
  ) {
    validateEventLoopHoldDeadline(cryptoHoldTimeoutMs)
  }

  async verify(keyId: string, canonicalPayload: string, signature: string): Promise<boolean> {
    try {
      const file = Bun.file(this.path)
      // Revocation and secret-file replacement must take effect even when a
      // writer preserves mtime or two updates share its timestamp resolution.
      const raw = await file.text()
      if (!this.cached || this.cached.raw !== raw) {
        const value = JSON.parse(raw) as RuntimeConfigTrustDocument
        if (value?.schema !== RUNTIME_CONFIG_TRUST_SCHEMA) return false
        this.cached = { raw, verifier: new Ed25519ProjectionVerifier(await importPublicKeys(value[this.section]), this.cryptoHoldTimeoutMs) }
      }
      return this.cached.verifier.verify(keyId, canonicalPayload, signature)
    } catch {
      return false
    }
  }
}

export async function loadRuntimeConfigTrust(path: string, cryptoHoldTimeoutMs = runtimeConfigCryptoHoldTimeoutMs()): Promise<{
  projectionVerifier: RuntimeConfigProjectionVerifier
  adminVerifier: RuntimeConfigProjectionVerifier
  adminMaxClockSkewMs: number
}> {
  const value = JSON.parse(await readFile(path, 'utf8')) as RuntimeConfigTrustDocument
  if (value?.schema !== RUNTIME_CONFIG_TRUST_SCHEMA) throw new Error('runtime_config_trust_schema_invalid')
  if (!Number.isInteger(value.admin_max_clock_skew_ms) || value.admin_max_clock_skew_ms < 0 || value.admin_max_clock_skew_ms > 2_147_483_647) {
    throw new Error('runtime_config_trust_admin_clock_skew_invalid')
  }
  return {
    projectionVerifier: new Ed25519ProjectionVerifier(await importPublicKeys(value.projection_writers), cryptoHoldTimeoutMs),
    adminVerifier: new Ed25519ProjectionVerifier(await importPublicKeys(value.admin_issuers), cryptoHoldTimeoutMs),
    adminMaxClockSkewMs: value.admin_max_clock_skew_ms,
  }
}

export async function loadRuntimeConfigProjectionSigner(
  keyId: string,
  seedPath: string,
  cryptoHoldTimeoutMs = runtimeConfigCryptoHoldTimeoutMs(),
): Promise<RuntimeConfigProjectionSigner> {
  if (!/^[a-z0-9][a-z0-9._-]{0,127}$/.test(keyId)) throw new Error('runtime_config_signing_key_id_invalid')
  const encoded = (await readFile(seedPath, 'utf8')).trim()
  const seed = Buffer.from(encoded, 'base64')
  if (seed.length !== 32 || seed.toString('base64') !== encoded) throw new Error('runtime_config_signing_seed_invalid')
  const prefix = Buffer.from('302e020100300506032b657004220420', 'hex')
  const privateKey = await crypto.subtle.importKey('pkcs8', Buffer.concat([prefix, seed]), { name: 'Ed25519' }, false, ['sign'])
  return new Ed25519ProjectionSigner(keyId, privateKey, cryptoHoldTimeoutMs)
}

async function importPublicKeys(values: Record<string, string>): Promise<Map<string, CryptoKey>> {
  if (!values || typeof values !== 'object' || Array.isArray(values)) throw new Error('runtime_config_trust_keys_invalid')
  const result = new Map<string, CryptoKey>()
  for (const [keyId, encoded] of Object.entries(values)) {
    if (!/^[a-z0-9][a-z0-9._-]{0,127}$/.test(keyId)) throw new Error('runtime_config_trust_key_id_invalid')
    const raw = Buffer.from(encoded, 'base64')
    if (raw.length !== 32 || raw.toString('base64') !== encoded) throw new Error('runtime_config_trust_public_key_invalid')
    result.set(keyId, await crypto.subtle.importKey('raw', raw, { name: 'Ed25519' }, false, ['verify']))
  }
  return result
}
