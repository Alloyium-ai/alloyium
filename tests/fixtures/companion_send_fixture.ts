import { mkdir, writeFile, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { canonicalJson, emptyRuntimeConfigSnapshot, RuntimeConfigResolver } from '../../src/runtime/runtime_config_plane.ts'
import { Ed25519ProjectionSigner, Ed25519ProjectionVerifier, RedisRuntimeConfigProjection,
  RedisRuntimeConfigProvider, MemoryProjectionConsumerStateStore } from '../../src/runtime/runtime_config_projection.ts'
import { signSourceObservation, sourceObservationKey } from '../../src/runtime/runtime_config_source_observation.ts'
import { TunnelGuard, type TunnelDispatch } from '../../src/companion/tunnel_guard.ts'
import { COMPANION_SEND_SCHEMA } from '../../src/companion/companion_send.ts'
import { COMPANION_INITIAL_SEND_RECIPIENTS } from './companion_send_targets.ts'
import { dedicatedPolicy, dedicatedEnrollment } from './companion_core_fixture.ts'
import type { TunnelPolicy } from '../../src/companion/tunnel_policy.ts'

export function senderPolicy(): TunnelPolicy {
  const policy = dedicatedPolicy()
  policy.tools.push({ name: 'a2a_send' }); policy.writes_enabled = true
  policy.peer_ids = [...COMPANION_INITIAL_SEND_RECIPIENTS]
  policy.resources = []
  policy.send = { recipients: [...COMPANION_INITIAL_SEND_RECIPIENTS], message_types: ['msg', 'request'],
    body_schema: COMPANION_SEND_SCHEMA, body_max_bytes: 4096, body_fields: {},
    delegation: { schema: 'alloyium.mcp.tunnel.send-delegation.v1', owner_peer_id: policy.peer_id, delegation_actor: policy.peer_id } }
  return policy
}

export class SenderRedis {
  values = new Map<string, string>(); audits: any[] = []
  auditUnavailable = false
  async get(key: string) { return this.values.get(key) ?? null }
  async set(key: string, value: string) { this.values.set(key, value); return 'OK' }
  async send(command: string, args: string[]): Promise<unknown> {
    if (command === 'XADD') {
      if (this.auditUnavailable) throw new Error('isolated audit failure')
      this.audits.push(JSON.parse(args[3]!)); return '1-0'
    }
    if (command !== 'EVAL') throw new Error('isolated command unsupported')
    const count = Number(args[1]), keys = args.slice(2, 2 + count), values = args.slice(2 + count)
    if (args[0]!.includes("return 'activated'")) {
      // RedisRuntimeConfigProjection uses a CAS script. Keep its source pointer rules.
      const previous = await this.get(keys[0]!)
      if (previous ? JSON.parse(previous).payload.revision !== Number(values[0]) : values[0] !== '-1') throw new Error('fixture parent conflict')
      this.values.set(keys[1]!, values[1]!); this.values.set(keys[0]!, values[2]!)
      return 'activated'
    }
    const reserve = args[0]!.includes("return 'reserved'")
    if (reserve ? this.values.has(keys[0]!) : this.values.get(keys[0]!) !== values[0]) return reserve ? 'consumed' : 'changed'
    if (this.auditUnavailable) throw new Error('isolated audit failure')
    this.audits.push(JSON.parse(values[reserve ? 1 : 2]!))
    this.values.set(keys[0]!, values[reserve ? 0 : 1]!); return reserve ? 'reserved' : 'completed'
  }
}

let sequence = 0
export async function senderFixture(dispatch: TunnelDispatch) {
  const stamp = String(Date.now()).match(/.{1,3}/g)!.join('.')
  const directory = join(tmpdir(), `sender.${stamp}.${++sequence}`)
  await mkdir(directory, { mode: 0o700 })
  const policy = senderPolicy(), redis = new SenderRedis(), enrollment = dedicatedEnrollment()
  const keys = await crypto.subtle.generateKey('Ed25519', true, ['sign', 'verify']) as CryptoKeyPair
  const signer = new Ed25519ProjectionSigner('fixture', keys.privateKey)
  const verifier = new Ed25519ProjectionVerifier(new Map([['fixture', keys.publicKey]]))
  const publisher = new RedisRuntimeConfigProjection(redis, 'dev', signer, verifier)
  let now = Date.now(), revision = 0, snapshot: ReturnType<typeof emptyRuntimeConfigSnapshot>
  policy.audit.digest.file = join(directory, 'digest-key.json')
  await writeFile(policy.audit.digest.file, canonicalJson({ schema: 'alloyium.mcp.tunnel.audit-key.v1',
    key_id: 'fixture-audit', key_b64: Buffer.alloc(32, 9).toString('base64') }), { mode: 0o600 })
  const resolver = new RuntimeConfigResolver(new RedisRuntimeConfigProvider(redis, 'dev', verifier,
    new MemoryProjectionConsumerStateStore(), () => now), { nowMs: () => now, requireLiveSourceObservation: true })
  const session = { peerId: policy.peer_id, sessionId: crypto.randomUUID(), deploymentId: 'dev', busId: policy.bus_id, hostId: 'nodeb' }
  const makeGuard = () => new TunnelGuard(enrollment, { ...session, sessionId: crypto.randomUUID() }, resolver, redis, dispatch, () => now)
  const guard = makeGuard()
  const observe = async () => redis.set(sourceObservationKey('dev'), await signSourceObservation(snapshot!, now, signer))
  const publish = async () => {
    snapshot = emptyRuntimeConfigSnapshot('dev', { actor_id: 'fixture', reason: 'isolated scoped sender', recorded_at: new Date(now).toISOString() },
      { freshness: { authorization_stale_after_ms: 300000, configuration_stale_after_ms: 600000 }, project_registry_mode: 'store' })
    snapshot.parent_revision = revision || null; snapshot.revision = ++revision
    snapshot.config = [{ entry_id: 'sender', key: 'mcp.tunnel.policy', value: structuredClone(policy), subject_pattern: policy.peer_id,
      target_pattern: policy.peer_id, provenance: { actor_id: 'fixture', reason: 'isolated scoped sender', recorded_at: snapshot.committed_at } }]
    await publisher.publish(snapshot, snapshot.parent_revision)
    await observe()
  }
  await publish()
  return { policy, redis, guard, enrollment, resolver, session, makeGuard, publish, observe, advance(ms: number) { now += ms },
    close: () => rm(directory, { recursive: true, force: true }) }
}
