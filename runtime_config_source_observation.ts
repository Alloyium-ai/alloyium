import { canonicalJson, snapshotSha256, type RuntimeConfigSnapshot } from './runtime_config_plane.ts'
import type { RuntimeConfigProjectionSigner, RuntimeConfigProjectionVerifier } from './runtime_config_projection.ts'

const VERIFIED = Symbol('runtime-config.verified-source')
const SCHEMA = 'alloyium.runtime-config.source-observation.v1'
const ENVELOPE = 'alloyium.runtime-config.source-observation-envelope.v1'
type Observation = { schema: typeof SCHEMA; deployment_id: string; revision: number; snapshot_sha256: string; observed_at_ms: number }
export type VerifiedSourceObservation = Readonly<Observation & { [VERIFIED]: true }>

export const sourceObservationKey = (deployment: string) => `alloyium:runtime-config:${deployment}:source-observation`

function validObservation(value: any): value is Observation {
  return value && Object.keys(value).sort().join(',') === 'deployment_id,observed_at_ms,revision,schema,snapshot_sha256'
    && value.schema === SCHEMA && /^[a-z0-9][a-z0-9._-]{0,127}$/.test(value.deployment_id)
    && Number.isSafeInteger(value.revision) && value.revision > 0
    && /^[a-f0-9]{64}$/.test(value.snapshot_sha256)
    && Number.isSafeInteger(value.observed_at_ms) && value.observed_at_ms > 0
}

/** Sign a short source observation without changing any snapshot or its commit timestamp. */
export async function signSourceObservation(snapshot: RuntimeConfigSnapshot, observedAt: number,
  signer: RuntimeConfigProjectionSigner): Promise<string> {
  const payload: Observation = { schema: SCHEMA, deployment_id: snapshot.deployment_id, revision: snapshot.revision,
    snapshot_sha256: snapshotSha256(snapshot), observed_at_ms: observedAt }
  if (!validObservation(payload)) throw new Error('runtime_config_source_observation_invalid')
  const unsigned = { schema: ENVELOPE, alg: 'Ed25519', key_id: signer.keyId, payload }
  return canonicalJson({ ...unsigned, signature: await signer.sign(canonicalJson(unsigned)) })
}

/** Only a fresh trusted signature bound to this exact snapshot can supply live authority. */
export async function verifySourceObservation(raw: string | null, snapshot: RuntimeConfigSnapshot,
  verifier: RuntimeConfigProjectionVerifier, now: number, floor = 0, expectedKeyId?: string): Promise<VerifiedSourceObservation | null> {
  if (!raw || raw.length > 4096) return null
  try {
    const envelope = JSON.parse(raw), { signature, ...unsigned } = envelope
    if (Object.keys(envelope).sort().join(',') !== 'alg,key_id,payload,schema,signature'
      || envelope.schema !== ENVELOPE || envelope.alg !== 'Ed25519'
      || expectedKeyId !== undefined && envelope.key_id !== expectedKeyId
      || !/^[a-z0-9][a-z0-9._-]{0,127}$/.test(envelope.key_id) || typeof signature !== 'string'
      || !validObservation(envelope.payload)) return null
    const value: Observation = envelope.payload
    if (value.deployment_id !== snapshot.deployment_id || value.revision !== snapshot.revision
      || value.snapshot_sha256 !== snapshotSha256(snapshot) || value.observed_at_ms < Date.parse(snapshot.committed_at)
      || value.observed_at_ms < floor || value.observed_at_ms > now
      || now - value.observed_at_ms >= Math.min(snapshot.freshness.authorization_stale_after_ms, snapshot.freshness.configuration_stale_after_ms)) return null
    if (!await verifier.verify(envelope.key_id, canonicalJson(unsigned), signature)) return null
    return Object.freeze({ ...value, [VERIFIED]: true as const })
  } catch { return null }
}

export function sourceAuthorityDeadline(value: VerifiedSourceObservation | undefined, snapshot: RuntimeConfigSnapshot, now: number): number | null {
  if (!value || value[VERIFIED] !== true || value.deployment_id !== snapshot.deployment_id || value.revision !== snapshot.revision
    || value.snapshot_sha256 !== snapshotSha256(snapshot) || value.observed_at_ms > now) return null
  const deadline = value.observed_at_ms + Math.min(snapshot.freshness.authorization_stale_after_ms, snapshot.freshness.configuration_stale_after_ms)
  return Number.isSafeInteger(deadline) && now < deadline ? deadline : null
}
