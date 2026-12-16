import { z } from 'zod'
import { constants } from 'node:fs'
import { mkdir, open, realpath, rename, stat, unlink } from 'node:fs/promises'
import { dirname } from 'node:path'
import { randomUUID } from 'node:crypto'
import { bindDirectRequester, type RuntimeConfigResolver } from '../runtime/runtime_config_plane.ts'
import { readTunnelEnrollment } from './tunnel_enrollment_record.ts'
import { readTunnelPolicy, validateTunnelBinding, publicFingerprint, sha256 } from './tunnel_policy.ts'
import { readTunnelSecretFile } from './tunnel_secret_file.ts'

// This is a configuration protocol key, never an operational default.
export const TUNNEL_SHIM_CONFIG_KEY = 'mcp.tunnel.shim'
const path = z.string().refine(value => value.startsWith('/') && !/[\0\r\n]/.test(value)
  && !value.includes('//') && !value.split('/').some(part => part === '.' || part === '..'))
const positive = z.number().int().positive().max(Number.MAX_SAFE_INTEGER)
const timer = positive.max(2_147_483_647) // JavaScript timer representation invariant.
const fingerprint = z.string().regex(/^(?:[a-f0-9]{2}:){31}[a-f0-9]{2}$/)
const metadata = z.string().min(1)
const artifactPath = z.union([path, z.string().regex(/^alloyium:companion:(?:[a-f0-9]{2}:){19}[a-f0-9]{2}$/)])
  .transform(value => value.startsWith('alloyium:companion:')
    ? `/opt/alloyium/companion/${value.slice('alloyium:companion:'.length).replaceAll(':', '')}/bin/a2a-shim` : value)
export const tunnelShimSettingsSchema = z.strictObject({
  schema: z.literal('alloyium.mcp.tunnel.shim.v1'),
  core_sock: path, access_file: path, subscriptions: metadata, lease_ms: timer,
  artifact: z.strictObject({ path: artifactPath, sha256_fingerprint: fingerprint, max_bytes: positive }),
  timers: z.strictObject({
    hello_timeout_ms: timer, request_timeout_ms: timer, mcp_request_timeout_ms: timer, connect_timeout_ms: timer,
    reconnect_min_ms: timer, reconnect_max_ms: timer, ping_interval_ms: timer, inbox_wait_grace_ms: timer, inbox_wait_max_ms: timer,
  }),
  limits: z.strictObject({
    poll_ms: timer, stdin_queue: positive, uds_queue: positive, max_pending: positive,
    // MAX_FRAME minus its one-byte type is a frozen UDS protocol invariant.
    max_message_bytes: positive.max(16 * 1024 * 1024 - 1), max_header_bytes: positive,
    reconnect_attempts: z.number().int().nonnegative().max(0xffffffff),
  }),
  proto: z.strictObject({
    protocol_version: metadata, a2a: z.strictObject({ min: z.literal(1), max: z.literal(1) }), features: z.array(metadata),
    app: z.strictObject({ name: metadata, version: metadata, revision: metadata.optional(), build_id: metadata.optional() }),
  }),
}).refine(value => value.timers.reconnect_min_ms <= value.timers.reconnect_max_ms && value.lease_ms > value.limits.poll_ms)
export type TunnelShimSettings = z.infer<typeof tunnelShimSettingsSchema>
export type TunnelShimCapsule = {
  schema: 'alloyium.mcp.tunnel.shim-capsule.v1'; revision: number; valid_until_ms: number;
  config: Record<string, unknown>; limits: TunnelShimSettings['limits']; proto: TunnelShimSettings['proto'];
}

/** Construct private IPC only from a fresh signed projection and permanent enrollment. */
export async function readTunnelShimConfig(input: {
  resolver: RuntimeConfigResolver; redis: { get(key: string): Promise<string | null> }; peerId: string; physicalHost: string;
}, now = Date.now()): Promise<{ settings: TunnelShimSettings; capsule: TunnelShimCapsule }> {
  const read = await input.resolver.verifiedConfig({ requester: bindDirectRequester(input.peerId), key: TUNNEL_SHIM_CONFIG_KEY, target: input.peerId })
  if (!read.found || !read.effective_revision || !read.authoritative_until_ms) throw new Error('tunnel_shim_projection_unavailable')
  const settings = tunnelShimSettingsSchema.parse(read.value)
  const enrollment = await readTunnelEnrollment(input.redis, input.peerId)
  if (!enrollment) throw new Error('tunnel_shim_not_enrolled')
  const policy = await readTunnelPolicy(input.resolver, input.peerId)
  if (policy.revision !== read.effective_revision || policy.sha256 !== read.projection_sha256) throw new Error('tunnel_shim_policy_changed')
  validateTunnelBinding(enrollment, {
    peerId: input.peerId, sessionId: 'bootstrap', deploymentId: enrollment.deployment_id,
    busId: enrollment.bus_id, hostId: input.physicalHost,
  }, policy.value)
  // Reuse the algorithm's fixed Ed25519 encoding; operational paths are live.
  const encoded = await readTunnelSecretFile(settings.access_file)
  const bytes = Buffer.from(encoded, 'base64')
  if (bytes.length !== 32 || bytes.toString('base64') !== encoded) throw new Error('tunnel_shim_key_invalid')
  const { createPrivateKey, createPublicKey } = await import('node:crypto')
  const key = createPrivateKey({ key: Buffer.concat([Buffer.from('302e020100300506032b657004220420', 'hex'), bytes]), format: 'der', type: 'pkcs8' })
  if (sha256(createPublicKey(key).export({ format: 'der', type: 'spki' }).subarray(-32)) !== enrollment.public_key_sha256) throw new Error('tunnel_shim_key_conflict')
  return { settings, capsule: {
    schema: 'alloyium.mcp.tunnel.shim-capsule.v1', revision: read.effective_revision,
    valid_until_ms: Math.min(now + settings.lease_ms, read.authoritative_until_ms),
    config: {
      agent_id: enrollment.peer_id, signing_key_path: settings.access_file, sig_alg: 'ed25519', core_sock: settings.core_sock,
      subs_key: settings.subscriptions, deployment_id: enrollment.deployment_id, bus_id: enrollment.bus_id, host_id: enrollment.host_id,
      tool_only: true, inbox_db_path: null, ...settings.timers,
    }, limits: settings.limits, proto: settings.proto,
  } }
}

/** Verify a CI/registry artifact selected by audited configuration, without mutable symlinks. */
export async function verifyTunnelShimArtifact(settings: TunnelShimSettings): Promise<void> {
  if (await realpath(settings.artifact.path) !== settings.artifact.path) throw new Error('tunnel_shim_artifact_symlink')
  const handle = await open(settings.artifact.path, constants.O_RDONLY | constants.O_NOFOLLOW)
  try {
    const info = await handle.stat()
    // Registry packages may be root-owned; they must not be writable by others.
    if (!info.isFile() || (info.uid !== 0 && info.uid !== process.getuid?.()) || info.mode & 0o022 || !(info.mode & 0o111) || info.size > settings.artifact.max_bytes) throw new Error('tunnel_shim_artifact_invalid')
    if (publicFingerprint(sha256(await handle.readFile())) !== settings.artifact.sha256_fingerprint) throw new Error('tunnel_shim_artifact_digest')
  } finally { await handle.close() }
}

/** Atomic private IPC replacement; invalidation never kills or restarts the child. */
export async function writeTunnelShimCapsule(file: string, capsule: TunnelShimCapsule | { revoked: true }): Promise<void> {
  await writeTunnelPrivateFile(file, JSON.stringify(capsule))
}

/** Write a private generated profile or capsule with an atomic durable rename. */
export async function writeTunnelPrivateFile(file: string, contents: string): Promise<void> {
  const parent = dirname(file)
  await mkdir(parent, { recursive: true, mode: 0o700 })
  const info = await stat(parent)
  if (await realpath(parent) !== parent || !info.isDirectory() || info.mode & 0o077 || info.uid !== process.getuid?.()) throw new Error('tunnel_shim_capsule_parent')
  const staged = `${file}.${randomUUID()}`
  const handle = await open(staged, constants.O_WRONLY | constants.O_CREAT | constants.O_EXCL | constants.O_NOFOLLOW, 0o600)
  try {
    try { await handle.writeFile(contents); await handle.sync() } finally { await handle.close() }
    await rename(staged, file)
  } finally { await unlink(staged).catch(() => {}) }
  const directory = await open(parent, constants.O_RDONLY)
  try { await directory.sync() } finally { await directory.close() }
}
