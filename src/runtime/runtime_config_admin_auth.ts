import { canonicalJson } from './runtime_config_plane.ts'
import type { RuntimeConfigProjectionVerifier } from './runtime_config_projection.ts'

export const RUNTIME_CONFIG_ADMIN_CREDENTIAL_SCHEMA = 'alloyium.runtime-config.admin-credential.v1' as const

const ADMIN_BRAND: unique symbol = Symbol('alloyium.runtime-config.admin')

export type RuntimeConfigAdminClaims = {
  schema: typeof RUNTIME_CONFIG_ADMIN_CREDENTIAL_SCHEMA
  credential_id: string
  subject_id: string
  deployments: string[]
  capabilities: string[]
  issued_at: string
  expires_at: string
}

export type SignedRuntimeConfigAdminCredential = {
  schema: 'alloyium.runtime-config.admin-credential-envelope.v1'
  alg: 'Ed25519'
  key_id: string
  claims: RuntimeConfigAdminClaims
  signature: string
}

export type AuthenticatedRuntimeConfigAdmin = Readonly<RuntimeConfigAdminClaims & {
  readonly [ADMIN_BRAND]: true
}>

export type RuntimeConfigAdminRequest = {
  principal: AuthenticatedRuntimeConfigAdmin
  request_id: string
  reason: string
}

export async function authenticateRuntimeConfigAdmin(
  credential: unknown,
  verifier: RuntimeConfigProjectionVerifier,
  nowMs = Date.now(),
  maxClockSkewMs = 0,
): Promise<AuthenticatedRuntimeConfigAdmin> {
  validateClockSkew(maxClockSkewMs)
  if (!validCredentialEnvelope(credential)) throw new Error('runtime_config_admin_credential_invalid')
  const { signature, ...unsigned } = credential
  if (!await verifier.verify(credential.key_id, canonicalJson(unsigned), signature)) {
    throw new Error('runtime_config_admin_credential_untrusted')
  }
  const claims = credential.claims
  const issuedAt = Date.parse(claims.issued_at)
  const expiresAt = Date.parse(claims.expires_at)
  if (!Number.isFinite(issuedAt) || !Number.isFinite(expiresAt) || issuedAt > nowMs + maxClockSkewMs || expiresAt <= nowMs || expiresAt <= issuedAt) {
    throw new Error('runtime_config_admin_credential_expired')
  }
  return Object.freeze({
    ...structuredClone(claims),
    deployments: Object.freeze([...claims.deployments]),
    capabilities: Object.freeze([...claims.capabilities]),
    [ADMIN_BRAND]: true as const,
  })
}

/** Construct a principal only from identity data that a trusted transport already verified. */
export function bindVerifiedRuntimeConfigAdmin(claims: RuntimeConfigAdminClaims, nowMs = Date.now(), maxClockSkewMs = 0): AuthenticatedRuntimeConfigAdmin {
  validateClockSkew(maxClockSkewMs)
  validateClaims(claims)
  if (Date.parse(claims.issued_at) > nowMs + maxClockSkewMs || Date.parse(claims.expires_at) <= nowMs) {
    throw new Error('runtime_config_admin_credential_expired')
  }
  return Object.freeze({
    ...structuredClone(claims),
    deployments: Object.freeze([...claims.deployments]),
    capabilities: Object.freeze([...claims.capabilities]),
    [ADMIN_BRAND]: true as const,
  })
}

function validateClockSkew(value: number): void {
  if (!Number.isInteger(value) || value < 0 || value > 2_147_483_647) {
    throw new Error('runtime_config_admin_clock_skew_invalid')
  }
}

export function authorizeRuntimeConfigAdmin(request: RuntimeConfigAdminRequest, deploymentId: string, capability: string, nowMs = Date.now()): void {
  const principal = request?.principal
  if (!principal || principal[ADMIN_BRAND] !== true) throw new Error('runtime_config_admin_unauthenticated')
  if (Date.parse(principal.expires_at) <= nowMs) throw new Error('runtime_config_admin_credential_expired')
  if (!principal.deployments.includes(deploymentId) && !principal.deployments.includes('*')) throw new Error('runtime_config_admin_deployment_denied')
  if (!principal.capabilities.includes(capability) && !principal.capabilities.includes('runtime-config.*')) throw new Error('runtime_config_admin_capability_denied')
  if (!/^[0-9a-f]{8}-[0-9a-f]{4}-[1-5][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i.test(request.request_id)) throw new Error('runtime_config_admin_request_id_invalid')
  if (!request.reason?.trim() || request.reason.length > 2000) throw new Error('runtime_config_admin_reason_invalid')
}

function validCredentialEnvelope(value: unknown): value is SignedRuntimeConfigAdminCredential {
  if (!value || typeof value !== 'object') return false
  const record = value as SignedRuntimeConfigAdminCredential
  if (record.schema !== 'alloyium.runtime-config.admin-credential-envelope.v1' || record.alg !== 'Ed25519') return false
  if (!/^[a-z0-9][a-z0-9._-]{0,127}$/.test(record.key_id ?? '') || typeof record.signature !== 'string') return false
  try { validateClaims(record.claims); return true } catch { return false }
}

function validateClaims(claims: RuntimeConfigAdminClaims): void {
  const token = /^[a-z0-9][a-z0-9._-]{0,127}$/
  if (claims?.schema !== RUNTIME_CONFIG_ADMIN_CREDENTIAL_SCHEMA) throw new Error('bad_schema')
  if (!token.test(claims.credential_id ?? '') || !token.test(claims.subject_id ?? '')) throw new Error('bad_identity')
  if (!Array.isArray(claims.deployments) || claims.deployments.length === 0 || claims.deployments.some((value) => value !== '*' && !token.test(value))) throw new Error('bad_deployments')
  if (!Array.isArray(claims.capabilities) || claims.capabilities.length === 0 || claims.capabilities.some((value) => !/^[a-z0-9][a-z0-9.*_-]{0,191}$/.test(value))) throw new Error('bad_capabilities')
  if (!Number.isFinite(Date.parse(claims.issued_at)) || !Number.isFinite(Date.parse(claims.expires_at))) throw new Error('bad_dates')
}
