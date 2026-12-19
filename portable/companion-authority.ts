// The local Compose installation owns this projection. Its source of record is the
// private authority volume. Neither the tunnel client nor the core mounts it.
import { RedisClient } from 'bun'
import { randomBytes, randomUUID, createPrivateKey, createPublicKey } from 'node:crypto'
import { lstat, mkdir, realpath, readFile, writeFile } from 'node:fs/promises'
import { connect } from 'nats'
import { setTimeout as sleep } from 'node:timers/promises'
import { containerCoreBootstrap } from '../src/companion/companion_container.ts'
import { DEPLOYMENT_DEFINITIONS, materializeDeploymentEnv, resolveDeploymentContract,
  ensureRedisDeploymentSentinel, ensureNatsDeploymentSentinel } from '../deployment_contract.ts'
import { withCompanionAnchorLock } from '../src/companion/companion_anchor_lock.ts'
import { FileProjectionConsumerStateStore } from '../src/runtime/runtime_config_consumer.ts'
import { canonicalJson, snapshotSha256, type RuntimeConfigSnapshot } from '../src/runtime/runtime_config_plane.ts'
import { Ed25519ProjectionVerifier, parsePointer, parseSnapshot, RedisRuntimeConfigProjection,
  runtimeConfigActiveKey, runtimeConfigSnapshotKey, type RuntimeConfigRedis } from '../src/runtime/runtime_config_projection.ts'
import { loadRuntimeConfigProjectionSigner } from '../src/runtime/runtime_config_trust.ts'
import { signSourceObservation, sourceObservationKey } from '../src/runtime/runtime_config_source_observation.ts'
import { sha256, tunnelEnrollmentKey } from '../src/companion/tunnel_policy.ts'
import { readTunnelSecretFile } from '../src/companion/tunnel_secret_file.ts'
import { writeTunnelPrivateFile } from '../src/companion/tunnel_shim_config.ts'
import { ROOT, CORE_ID, PEER_ID, AUDIT_KEY_ID, companionProfile } from './companion-profile.ts'

const AUTHORITY = '/authority'
const WRITER = 'companion-local'
const READY = '/tmp/companion-ready'
const deployment = DEPLOYMENT_DEFINITIONS.dev
const activeKey = runtimeConfigActiveKey('dev')
const observationKey = sourceObservationKey('dev')
const secret = () => randomBytes(32).toString('base64')

async function privateDirectory(path: string) {
  const info = await lstat(path)
  if (await realpath(path) !== path || !info.isDirectory() || info.mode & 0o077 || info.uid !== process.getuid?.()) {
    throw new Error('companion_authority_permissions')
  }
}

async function optionalFile(path: string) {
  try { return await readTunnelSecretFile(path, 1 << 20) }
  catch (error: any) {
    if (error.code === 'ENOENT') return null
    throw error
  }
}

function publicKey(encoded: string) {
  const seed = Buffer.from(encoded, 'base64')
  if (seed.length !== 32 || seed.toString('base64') !== encoded) throw new Error('companion_invalid_seed')
  const key = createPrivateKey({ key: Buffer.concat([Buffer.from('302e020100300506032b657004220420', 'hex'), seed]),
    format: 'der', type: 'pkcs8' })
  return createPublicKey(key).export({ format: 'der', type: 'spki' }).subarray(-32).toString('base64')
}

// Persist different private keys for the two identities, audit, events and
// projection signing. A missing or exchanged volume must never rotate them.
export async function localIdentity(authority: string, root: string, canCreate: boolean) {
  const identityPath = authority + '/identity.json'
  const stamp = await optionalFile(identityPath)
  const fresh = stamp === null
  if (fresh && !canCreate) throw new Error('companion_authority_missing')
  for (const dir of [authority, root + '/core', root + '/peer', root + '/peer/key', root + '/audit']) await privateDirectory(dir)
  const signerFile = authority + '/signing.seed'
  const coreFile = root + '/core/signing.seed'
  const peerFile = root + '/peer/key/signing.seed'
  const auditFile = root + '/audit/digest-key.json'
  const eventFile = root + '/core/mcp-events.key'
  if (fresh) {
    const files = [signerFile, coreFile, peerFile, auditFile, eventFile, authority + '/source.json',
      root + '/core/bootstrap.json', root + '/peer/bootstrap.json', root + '/core/a2a-inbox.sqlite3']
    for (const file of files) {
      if (await lstat(file).catch((e: any) => { if (e.code !== 'ENOENT') throw e })) throw new Error('companion_partial_install')
    }
    const create = (path: string, value: string) => writeFile(path, value, { mode: 0o600, flag: 'wx', flush: true })
    for (const path of [signerFile, coreFile, peerFile, eventFile]) await create(path, secret())
    await create(auditFile, JSON.stringify({ schema: 'alloyium.mcp.tunnel.audit-key.v1', key_id: AUDIT_KEY_ID, key_b64: secret() }))
  }
  const identity = {
    requestId: stamp ? JSON.parse(stamp).requestId : randomUUID(),
    writer: publicKey(await readTunnelSecretFile(signerFile, 128)),
    core: publicKey(await readTunnelSecretFile(coreFile, 128)),
    peer: publicKey(await readTunnelSecretFile(peerFile, 128)),
    auditHash: sha256(await readTunnelSecretFile(auditFile, 1024)),
    eventHash: sha256(await readTunnelSecretFile(eventFile, 128)),
  }
  if (fresh) await writeTunnelPrivateFile(identityPath, canonicalJson(identity))
  else if (stamp !== canonicalJson(identity)) throw new Error('companion_identity_mismatch')
  return identity
}

export async function enrollConsumer(dir: string, writer: string, fresh: boolean) {
  const files = { trust_file: dir + '/trust.json', state_file: dir + '/state.json', state_key_file: dir + '/state.key',
    anchor_file: dir + '/anchor.json', anchor_key_file: dir + '/anchor.key' }
  const trust = canonicalJson({ schema: 'alloyium.runtime-config.trust.v1', projection_writers: { [WRITER]: writer },
    admin_issuers: {}, admin_max_clock_skew_ms: 0 })
  if (fresh && await optionalFile(files.trust_file) === null) await writeTunnelPrivateFile(files.trust_file, trust)
  if (await readTunnelSecretFile(files.trust_file, 4096) !== trust) throw new Error('companion_trust_mismatch')
  const consumer = new FileProjectionConsumerStateStore(files.state_file, files.state_key_file,
    { anchorPath: files.anchor_file, anchorKeyPath: files.anchor_key_file, allowBootstrap: false,
      withAnchorLock: withCompanionAnchorLock })
  await consumer.enroll({ create: fresh })
  return { redis_url: deployment.redisUrl, deployment_id: 'dev', ...files }
}

type Profile = Awaited<ReturnType<typeof companionProfile>>

async function prepareFiles({ profile }: Profile, writer: string, fresh: boolean) {
  for (const dir of [profile.core.temp_dir, profile.temp_dir]) {
    await mkdir(dir, { recursive: true, mode: 0o700 })
    await privateDirectory(dir)
  }
  const core = await enrollConsumer(ROOT + '/core', writer, fresh)
  const peer = await enrollConsumer(ROOT + '/peer', writer, fresh)
  const save = (path: string, data: unknown) => writeTunnelPrivateFile(path, JSON.stringify(data))
  await save(profile.core.bootstrap_file, { ...core, requester_id: CORE_ID })
  await save(profile.bootstrap_file, { ...peer, schema: 'alloyium.mcp.tunnel.bootstrap.v1', subject: PEER_ID,
    capsule_file: ROOT + '/peer/capsule.json', source_observation_required: true })
  await save(ROOT + '/core/container-bootstrap.json', containerCoreBootstrap(profile))
  const digest = (await readFile('/opt/alloyium/manifest.sha256', 'utf8')).trim()
  if (!/^[a-f0-9]{64}$/.test(digest)
      || sha256(await Bun.file(profile.package_dir + '/install-manifest.json').bytes()) !== digest) {
    throw new Error('companion_manifest_mismatch')
  }
  await save(ROOT + '/client/service-bootstrap.json', { schema: 'alloyium.companion.service-bootstrap.v1',
    package_dir: profile.package_dir, manifest_sha256: digest, tunnel_bootstrap_file: profile.bootstrap_file })
}

async function prepareBus(redis: RedisClient) {
  const env = materializeDeploymentEnv({}, { deploymentId: 'dev', hostId: 'nodea' })
  const contract = resolveDeploymentContract(env, { required: true })!
  const nc = await connect({ servers: deployment.natsUrl })
  try {
    await ensureNatsDeploymentSentinel(nc, contract, { bootstrapIfMissing: true })
    await ensureRedisDeploymentSentinel(redis, contract, { bootstrapIfMissing: true })
    // A2AChannel.ensureStream owns the actual inbox stream and its limits.
  } finally { await nc.close() }
}

// Enrollment and public key registration must be atomic. Once installed,
// deletion of any one binding is a revocation, never a request to recreate it.
const REGISTER = `
local empty = true
for i = 1, 3 do
  if redis.call('EXISTS', KEYS[i]) == 1 then empty = false end
end
if empty and ARGV[4] == 'create' and redis.call('EXISTS', KEYS[4], KEYS[5]) == 0 then
  for i = 1, 3 do redis.call('SET', KEYS[i], ARGV[i]) end
end
for i = 1, 3 do
  if redis.call('GET', KEYS[i]) ~= ARGV[i] then return 0 end
end
return 1`

const RENEW = `
for i = 1, 4 do
  if redis.call('GET', KEYS[i]) ~= ARGV[i] then return 0 end
end
redis.call('SET', KEYS[5], ARGV[5])
return 1`

export async function registerLocalPeer(redis: RuntimeConfigRedis, bindings: Map<string, string>, fresh: boolean) {
  const keys = [...bindings.keys(), activeKey, observationKey]
  if (bindings.size !== 3 || Number(await redis.send('EVAL', [REGISTER, '5', ...keys, ...bindings.values(), fresh ? 'create' : 'check'])) !== 1) {
    throw new Error('companion_registry_conflict')
  }
}

async function currentProjection(redis: RuntimeConfigRedis, verifier: Ed25519ProjectionVerifier) {
  const raw = await redis.get(activeKey)
  if (raw === null) return null
  const pointer = await parsePointer(raw, 'dev', verifier)
  if (!pointer || !await parseSnapshot(await redis.get(runtimeConfigSnapshotKey('dev', pointer.revision)) ?? '', pointer, verifier)) {
    throw new Error('companion_foreign_projection')
  }
  return { raw, pointer }
}

// Re-render from operator inputs on each boot. Only renderable profiles may
// ever be signed. A partial publication may resume at the same revision.
export async function planLocalRevision(
  saved: RuntimeConfigSnapshot | null, active: { revision: number; snapshot_sha256: string } | undefined,
  render: (revision: number, date: string) => Promise<Profile>,
) {
  if (!saved && active) throw new Error('companion_source_missing')
  const current = !!saved && active?.revision === saved.revision && snapshotSha256(saved) === active.snapshot_sha256
  if (saved && !current && (active?.revision ?? null) !== saved.parent_revision) throw new Error('companion_source_conflict')
  let next = await render(saved?.revision ?? 1, saved?.committed_at ?? new Date().toISOString())
  if (saved && snapshotSha256(next.snapshot) !== snapshotSha256(saved)) {
    if (!current) throw new Error('companion_source_changed_during_publication')
    next = await render(saved.revision + 1, new Date().toISOString())
  }
  return { next, publish: next.snapshot.revision !== active?.revision }
}

async function serve(redis: RedisClient, signal: AbortSignal) {
  const source = AUTHORITY + '/source.json'
  const stored = await optionalFile(source)
  const fresh = stored === null && await redis.get(activeKey) === null
  const identity = await localIdentity(AUTHORITY, ROOT, fresh)
  const signer = await loadRuntimeConfigProjectionSigner(WRITER, AUTHORITY + '/signing.seed')
  const writer = await crypto.subtle.importKey('raw', Buffer.from(identity.writer, 'base64'), 'Ed25519', false, ['verify'])
  const verifier = new Ed25519ProjectionVerifier(new Map([[WRITER, writer]]))
  const active = await currentProjection(redis, verifier)
  const { next, publish } = await planLocalRevision(stored === null ? null : JSON.parse(stored), active?.pointer,
    (revision, date) => companionProfile(identity.peer, revision, date, identity.requestId))
  await prepareBus(redis)
  await prepareFiles(next, identity.writer, fresh)
  const bindings = new Map([
    [deployment.namespace.A2A_PUBKEY_KEY_PREFIX + CORE_ID, identity.core],
    [next.enrollment.public_registry_key, identity.peer],
    [tunnelEnrollmentKey(PEER_ID), canonicalJson(next.enrollment)],
  ])
  await registerLocalPeer(redis, bindings, fresh)
  const snapshot = next.snapshot
  const serialized = canonicalJson(snapshot)
  if (publish) {
    await writeTunnelPrivateFile(source, serialized)
    const projection = new RedisRuntimeConfigProjection(redis, 'dev', signer, verifier)
    await projection.publish(snapshot, snapshot.parent_revision)
  }
  const verified = await currentProjection(redis, verifier)
  if (!verified || verified.pointer.snapshot_sha256 !== snapshotSha256(snapshot)) throw new Error('companion_publish_failed')

  // Re-observe the local durable source, never the bus as its own authority.
  // A changed source, pointer or identity stops renewal. Consumers enforce TTL.
  while (!signal.aborted) {
    if (await optionalFile(source) !== serialized) throw new Error('companion_source_changed')
    const observation = await signSourceObservation(snapshot, Date.now(), signer)
    const ok = await redis.send('EVAL', [RENEW, '5', ...bindings.keys(), activeKey, observationKey,
      ...bindings.values(), verified.raw, observation])
    if (Number(ok) !== 1) throw new Error('companion_observation_refused')
    await writeFile(READY, String(Date.now()), { mode: 0o600 })
    try { await sleep(10_000, undefined, { signal }) } catch (error) { if (!signal.aborted) throw error }
  }
}

async function main() {
  if (process.env.ALLOYIUM_COMPANION_LOCAL !== '1' || deployment.redisUrl !== 'redis://redis:6379'
      || deployment.natsUrl !== 'nats://nats:4222') throw new Error('companion_local_only')
  process.umask(0o077)
  if (process.argv[2] === '--health') {
    const age = Date.now() - Number(await readTunnelSecretFile(READY, 32))
    if (!(age >= 0 && age < 25_000)) throw new Error('companion_authority_stale')
    return
  }
  const redis = new RedisClient(deployment.redisUrl)
  const stop = new AbortController()
  for (const signal of ['SIGTERM', 'SIGINT'] as const) process.once(signal, () => stop.abort())
  try { await serve(redis, stop.signal) } finally { redis.close() }
}

if (import.meta.main) main().catch(error => {
  const code = error instanceof Error && /^(?:companion|runtime_config|alloyium)_[a-z0-9_]+$/.test(error.message)
    ? error.message : 'companion_authority_failed'
  console.error(JSON.stringify({ error: code }))
  process.exitCode = 1
})
