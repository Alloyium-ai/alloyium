import { describe, expect, test } from 'bun:test'
import { REGISTERED_RUNTIME_CONFIG_SURFACES } from '../src/runtime/runtime_config_plane.ts'
import { Ed25519ProjectionSigner, Ed25519ProjectionVerifier, RedisRuntimeConfigProjection, type RuntimeConfigRedis } from '../src/runtime/runtime_config_projection.ts'
import { MemoryRuntimeConfigRepository, PostgresRuntimeConfigRepository, RuntimeConfigAdminService } from '../src/runtime/runtime_config_control_plane.ts'
import { bindVerifiedRuntimeConfigAdmin, type RuntimeConfigAdminRequest } from '../src/runtime/runtime_config_admin_auth.ts'
import { RuntimeConfigOutboxProjector } from '../src/runtime/runtime_config_projector.ts'

class FakeRedis implements RuntimeConfigRedis {
  readonly values = new Map<string, string>()
  unavailable = false

  async get(key: string): Promise<string | null> {
    if (this.unavailable) throw new Error('redis_unavailable')
    return this.values.get(key) ?? null
  }

  async send(command: string, args: string[]): Promise<unknown> {
    if (this.unavailable) throw new Error('redis_unavailable')
    if (command === 'SET') {
      const [key, value, mode] = args
      if (mode === 'NX' && this.values.has(key)) return null
      this.values.set(key, value)
      return 'OK'
    }
    if (command !== 'EVAL') throw new Error(`unsupported:${command}`)
    const [script, keyCount, activeKey, snapshotKey, ...values] = args
    expect(keyCount).toBe('2')
    const repair = script.includes('runtime_config_rebuild_cas_conflict')
    const [expectedRaw, snapshotJson, pointerJson] = repair ? [values[0], values[1], values[2]] : values
    const activeRaw = this.values.get(activeKey)
    if (repair) {
      if (expectedRaw === '__alloyium_missing__') {
        if (activeRaw != null) throw new Error('runtime_config_rebuild_cas_conflict')
      } else if (activeRaw !== expectedRaw) {
        throw new Error('runtime_config_rebuild_cas_conflict')
      }
    } else {
      const expected = Number(expectedRaw)
      if (activeRaw == null) {
        if (expected !== -1) throw new Error('runtime_config_parent_missing')
      } else if (JSON.parse(activeRaw).payload.revision !== expected) {
        throw new Error('runtime_config_parent_conflict')
      }
    }
    const existing = this.values.get(snapshotKey)
    if (existing != null && existing !== snapshotJson) throw new Error('runtime_config_immutable_conflict')
    if (existing == null) this.values.set(snapshotKey, snapshotJson)
    this.values.set(activeKey, pointerJson)
    return existing == null ? 'activated' : 'idempotent'
  }
}

const projectionKeys = await crypto.subtle.generateKey({ name: 'Ed25519' }, true, ['sign', 'verify']) as CryptoKeyPair
const TEST_NOW = Date.parse('2026-08-14T00:00:01.000Z')
const projectionSigner = new Ed25519ProjectionSigner('projection-test', projectionKeys.privateKey)
const projectionVerifier = new Ed25519ProjectionVerifier(new Map([['projection-test', projectionKeys.publicKey]]))
const adminPrincipal = bindVerifiedRuntimeConfigAdmin({
  schema: 'alloyium.runtime-config.admin-credential.v1',
  credential_id: 'admin-test-credential',
  subject_id: 'operator-test',
  deployments: ['dev'],
  capabilities: ['runtime-config.*'],
  issued_at: '2026-08-13T00:00:00.000Z',
  expires_at: '2099-08-14T00:00:00.000Z',
})

function adminRequest(reason: string, requestId = crypto.randomUUID()): RuntimeConfigAdminRequest {
  return { principal: adminPrincipal, request_id: requestId, reason }
}

function projection(redis: FakeRedis, deploymentId = 'dev', now = () => TEST_NOW): RedisRuntimeConfigProjection {
  return new RedisRuntimeConfigProjection(redis, deploymentId, projectionSigner, projectionVerifier, now)
}

async function projectNext(
  repository: MemoryRuntimeConfigRepository,
  redis: FakeRedis,
  now = Date.now(),
  workerId = 'projector-test',
): Promise<void> {
  const worker = new RuntimeConfigOutboxProjector(repository, (deploymentId) => projection(redis, deploymentId, () => now), {
    deploymentId: 'dev',
    workerId,
    leaseMs: 1_000,
    retryBaseMs: 10,
    retryMaxMs: 100,
    pollMs: 1,
    nowMs: () => now,
  })
  const result = await worker.runOnce()
  if (result.state !== 'projected') throw new Error(`runtime_config_test_projection_failed:${JSON.stringify(result)}`)
}

describe('artifact digest inheritance', () => {
  // A `revision begin` without digests wrote `{}` and erased the parent digests.
  // The reviewer bridge then refused every revision with `research_bridge_artifact_required`.
  const parentDigests = { 'reviewer-shim': 'a'.repeat(64), 'reviewer-models': 'b'.repeat(64) }
  const beginInput = { deployment_id: 'dev', actor_id: 'runtime-admin', reason: 'ordinary revision' }

  test('postgres begin without digests inherits the digests of the active parent', async () => {
    const sent: unknown[][] = []
    let created = 7
    const tx = { unsafe: async (statement: string, values: unknown[] = []) => {
      if (!statement.includes('author_begin_revision')) return [{ active_revision: 7, artifact_digests: parentDigests, replay: false }]
      sent.push(values)
      return [{ deployment_id: 'dev', revision: 8, parent_revision: created, state: 'draft', actor_id: 'runtime-admin',
        reason: 'ordinary revision', request_id: values[3], created_at: new Date(TEST_NOW), artifact_digests: values[8] }]
    } }
    const sql = { begin: async (callback: (executor: unknown) => Promise<unknown>) => callback(tx) }
    const repository = new PostgresRuntimeConfigRepository(sql as unknown as ConstructorParameters<typeof PostgresRuntimeConfigRepository>[0])
    expect((await repository.begin(beginInput)).artifact_digests).toEqual(parentDigests)
    // Explicit digests replace the default, and an explicit empty object clears them.
    await repository.begin({ ...beginInput, artifact_digests: {} })
    expect(sent.map(values => values[8])).toEqual([parentDigests, {}])
    // The active revision changed after the digest read: the transaction must fail.
    created = 9
    await expect(repository.begin(beginInput)).rejects.toThrow('runtime_config_active_revision_changed')
  })

  test('memory begin without digests inherits the digests of the active parent', async () => {
    const redis = new FakeRedis()
    const repository = new MemoryRuntimeConfigRepository(() => TEST_NOW)
    const admin = new RuntimeConfigAdminService(repository, projection(redis), undefined, () => TEST_NOW)
    const request = adminRequest('seed digests')
    const first = await admin.begin(request, { deployment_id: 'dev', artifact_digests: parentDigests,
      initial_freshness: { authorization_stale_after_ms: 100, configuration_stale_after_ms: 1000 }, initial_project_registry_mode: 'store' })
    for (const surface of Object.keys(REGISTERED_RUNTIME_CONFIG_SURFACES)) await admin.setMigrationMode(request, 'dev', first.revision, surface, 'store')
    await admin.validate(request, 'dev', first.revision)
    await admin.commit(request, 'dev', first.revision)
    await projectNext(repository, redis, TEST_NOW)
    expect((await repository.begin(beginInput)).artifact_digests).toEqual(parentDigests)
  })

})
