import { snapshotSha256, validateRuntimeConfigSnapshot, type RuntimeConfigSnapshot } from './runtime_config_plane.ts'
import { parsePointer, parseSnapshot, runtimeConfigActiveKey, runtimeConfigSnapshotKey,
  type RuntimeConfigRedis, type RuntimeConfigProjectionSigner, type RuntimeConfigProjectionVerifier } from './runtime_config_projection.ts'
import { signSourceObservation, sourceObservationKey, verifySourceObservation } from './runtime_config_source_observation.ts'

export type ActiveSource = { deployment_id: string; active_revision: number | null; committed_revision: number | null;
  snapshot: RuntimeConfigSnapshot | null; stored_hash: string | null; state: string }

const PUBLISH = `
if redis.call('GET', KEYS[1]) ~= ARGV[1] or redis.call('GET', KEYS[2]) ~= ARGV[2] then return 'source-drift' end
local previous=redis.call('GET', KEYS[3])
if (previous or '') ~= ARGV[3] then return 'observation-drift' end
if previous then
  local ok, old=pcall(cjson.decode,previous)
  if ok and type(old.payload)=='table' and tonumber(old.payload.observed_at_ms) and
    tonumber(old.payload.observed_at_ms)>tonumber(ARGV[5]) then return 'observation-rollback' end
end
redis.call('SET', KEYS[3], ARGV[4], 'PX', ARGV[6])
return 'observed'
`

function requireActiveSource(source: ActiveSource, deployment: string): RuntimeConfigSnapshot {
  const snapshot = source.snapshot
  if (source.deployment_id !== deployment || !snapshot || source.state !== 'active'
    || source.active_revision !== source.committed_revision || snapshot.revision !== source.active_revision
    || snapshot.deployment_id !== deployment || snapshotSha256(snapshot) !== source.stored_hash) throw new Error('runtime_config_source_not_current')
  validateRuntimeConfigSnapshot(snapshot)
  return snapshot
}

/** A healthy read-only database read, a second source check, and Redis CAS precede every lease. */
export async function observeActiveSource(input: { deployment: string; readSource(): Promise<ActiveSource>; redis: RuntimeConfigRedis;
  signer: RuntimeConfigProjectionSigner; verifier: RuntimeConfigProjectionVerifier; readTimeoutMs: number; now?: () => number; signal?: AbortSignal }): Promise<{ revision: number; observed_at_ms: number; deadline_ms: number }> {
  const now = input.now ?? Date.now, started = now()
  if (!Number.isSafeInteger(input.readTimeoutMs) || input.readTimeoutMs <= 0 || input.readTimeoutMs > 2_147_483_647) throw new Error('runtime_config_source_timeout_invalid')
  input.signal?.throwIfAborted()
  const snapshot = requireActiveSource(await input.readSource(), input.deployment)
  const activeKey = runtimeConfigActiveKey(input.deployment), snapshotKey = runtimeConfigSnapshotKey(input.deployment, snapshot.revision)
  const pointerRaw = await input.redis.get(activeKey), snapshotRaw = await input.redis.get(snapshotKey)
  if (!pointerRaw || !snapshotRaw) throw new Error('runtime_config_source_projection_missing')
  const pointer = await parsePointer(pointerRaw, input.deployment, input.verifier)
  const projected = pointer && await parseSnapshot(snapshotRaw, pointer, input.verifier)
  if (!projected || snapshotSha256(projected) !== snapshotSha256(snapshot)
    || JSON.parse(snapshotRaw).key_id !== input.signer.keyId) throw new Error('runtime_config_source_projection_mismatch')
  const key = sourceObservationKey(input.deployment), previous = await input.redis.get(key)
  const confirmed = requireActiveSource(await input.readSource(), input.deployment)
  if (snapshotSha256(confirmed) !== snapshotSha256(snapshot) || now() < started || now() - started > input.readTimeoutMs) throw new Error('runtime_config_source_read_stale')
  input.signal?.throwIfAborted()
  const raw = await signSourceObservation(snapshot, started, input.signer)
  const verified = await verifySourceObservation(raw, snapshot, input.verifier, now(), 0, input.signer.keyId)
  if (!verified) throw new Error('runtime_config_source_signer_untrusted')
  const lease = Math.min(snapshot.freshness.authorization_stale_after_ms, snapshot.freshness.configuration_stale_after_ms)
  const ttl = lease - (now() - started)
  if (ttl <= 0) throw new Error('runtime_config_source_read_stale')
  input.signal?.throwIfAborted()
  const result = await input.redis.send('EVAL', [PUBLISH, '3', activeKey, snapshotKey, key,
    pointerRaw, snapshotRaw, previous ?? '', raw, String(started), String(ttl)])
  if (result !== 'observed') throw new Error('runtime_config_source_concurrent_drift')
  return { revision: snapshot.revision, observed_at_ms: started, deadline_ms: started + lease }
}

/** Remove only this producer's last proof after a source failure; preserve a newer winner. */
export async function revokeSourceObservation(redis: RuntimeConfigRedis, deployment: string, observedAt: number): Promise<void> {
  await redis.send('EVAL', [`local raw=redis.call('GET',KEYS[1]); if not raw then return 0 end
    local ok,v=pcall(cjson.decode,raw); if ok and type(v.payload)=='table' and
      tonumber(v.payload.observed_at_ms)==tonumber(ARGV[1]) then return redis.call('DEL',KEYS[1]) end return 0`,
    '1', sourceObservationKey(deployment), String(observedAt)])
}
