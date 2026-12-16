import { z } from 'zod'
import { constants } from 'node:fs'
import { mkdir, open, realpath, stat } from 'node:fs/promises'
import { dirname } from 'node:path'
import { createPrivateKey, createPublicKey, randomBytes } from 'node:crypto'
import { bindDirectRequester, canonicalJson, type RuntimeConfigResolver } from '../runtime/runtime_config_plane.ts'
import { authorizeRuntimeConfigAdmin, type RuntimeConfigAdminRequest } from '../runtime/runtime_config_admin_auth.ts'
import { FileProjectionConsumerStateStore } from '../runtime/runtime_config_consumer.ts'
import { readTunnelSecretFile } from './tunnel_secret_file.ts'
import { openTunnelAuditKey } from './tunnel_audit.ts'
import { createTunnelVaultEntry, readTunnelVaultCapabilities, readTunnelVaultEntry, type TunnelVaultResponse } from './tunnel_vault.ts'
import { publicFingerprint, sha256, TUNNEL_ENROLLMENT_SCHEMA_V2, tunnelEnrollmentKey, tunnelKeyPrefix, type TunnelEnrollment } from './tunnel_policy.ts'

// Provisioning key, capability and schemas are protocol identifiers. Deployment,
// paths, endpoints, bounds and the assigned namespace are audited live values.
export const TUNNEL_MINT_CONFIG_KEY = 'mcp.tunnel.enrollment'
export const TUNNEL_MINT_CAPABILITY = 'mcp.tunnel.enroll'
const token = z.string().regex(/^[a-z0-9][a-z0-9._-]{0,127}$/)
const agent = z.string().regex(/^[a-z0-9-]{1,64}$/)
const path = z.string().refine(value => value.startsWith('/') && !/[\0\r\n]/.test(value)
  && !value.includes('//') && !value.split('/').some(part => part === '.' || part === '..'))
const positive = z.number().int().positive().max(Number.MAX_SAFE_INTEGER)
const mintConfigSchema = z.strictObject({
  schema: z.literal('alloyium.mcp.tunnel.mint.v1'), peer_id: agent, namespace: agent, host_id: agent,
  deployment_id: token, bus_id: token, ordinal: positive,
  vault_origin: z.string().refine(value => { try { const url = new URL(value); return url.protocol === 'https:' && url.origin === value && !url.username && !url.password } catch { return false } }),
  vault_mount: token.optional(), vault_path: z.string().regex(/^[a-z0-9_-]+(?:\/[a-z0-9_-]+)*$/),
  audit_digest: z.strictObject({ key_id: token, file: path }),
  materialized_file: path, public_registry_prefix: z.string().min(1),
  timeout_ms: positive.max(2_147_483_647), max_response_bytes: positive,
  consumer: z.strictObject({ state: path, state_key: path, anchor: path, anchor_key: path }),
}).superRefine((config, ctx) => {
  if (config.peer_id !== `${config.namespace}-${config.host_id}-${config.ordinal}`
    || /[\0\r\n*?\[\]]/.test(config.public_registry_prefix)) ctx.addIssue({ code: 'custom', message: 'invalid provisioning identity' })
})
export type TunnelMintConfig = z.infer<typeof mintConfigSchema>
export interface TunnelSeedStore { loadOrCreate(config: TunnelMintConfig): Promise<{ seedB64: string; reused: boolean }> }
type Registry = { get(key: string): Promise<string | null>; send(command: string, args: string[]): Promise<unknown> }

const ENROLL = `
local public=redis.call('GET', KEYS[1])
if public and public ~= ARGV[1] then return 'public-key-conflict' end
local enrolled=redis.call('GET', KEYS[2])
if enrolled then
  local ok, old=pcall(cjson.decode,enrolled)
  local candidate=cjson.decode(ARGV[2])
  if not ok or old.public_key_sha256 ~= candidate.public_key_sha256 or old.peer_id ~= candidate.peer_id
    or old.host_id ~= candidate.host_id or old.deployment_id ~= candidate.deployment_id
    or old.bus_id ~= candidate.bus_id or old.ordinal ~= candidate.ordinal
    or old.namespace ~= candidate.namespace or old.public_registry_key ~= candidate.public_registry_key then return 'enrollment-conflict' end
end
redis.call('XADD', KEYS[3], '*', 'event', ARGV[3])
if not public then redis.call('SET', KEYS[1], ARGV[1]) end
if not enrolled then redis.call('SET', KEYS[2], ARGV[2]) end
return enrolled and 'reenrolled' or 'enrolled'
`

async function mintConfig(resolver: RuntimeConfigResolver, peerId: string): Promise<{ value: TunnelMintConfig; revision: number; digest: string }> {
  const read = await resolver.verifiedConfig({ requester: bindDirectRequester(peerId), key: TUNNEL_MINT_CONFIG_KEY, target: peerId })
  if (!read.found || !read.effective_revision || !read.projection_sha256) throw new Error('tunnel_mint_projection_unavailable')
  const parsed = mintConfigSchema.safeParse(read.value)
  if (!parsed.success || parsed.data.peer_id !== peerId) throw new Error('tunnel_mint_config_invalid')
  return { value: parsed.data, revision: read.effective_revision, digest: read.projection_sha256 }
}

/** Mint/enroll a dedicated peer. This operation grants no tool, resource or issuer scope. */
export async function mintTunnelPeer(input: {
  resolver: RuntimeConfigResolver; redis: Registry; secrets: TunnelSeedStore; peerId: string; physicalHost: string;
  admin: RuntimeConfigAdminRequest; createConsumer: boolean;
}): Promise<{ ok: true; peer_id: string; public_key_fingerprint: string; revision: number; reused_key: boolean; outcome: string }> {
  const selected = await mintConfig(input.resolver, input.peerId)
  const config = selected.value
  authorizeRuntimeConfigAdmin(input.admin, config.deployment_id, TUNNEL_MINT_CAPABILITY)
  if (input.physicalHost !== config.host_id) throw new Error('tunnel_mint_host_mismatch')
  const auditKey = await openTunnelAuditKey({ digest: config.audit_digest })
  const { seedB64, reused } = await input.secrets.loadOrCreate(config)
  const seed = Buffer.from(seedB64, 'base64')
  // RFC 8410's Ed25519 PKCS8 wrapper is an algorithm encoding invariant.
  if (seed.length !== 32 || seed.toString('base64') !== seedB64) throw new Error('tunnel_mint_seed_invalid')
  const privateKey = createPrivateKey({ key: Buffer.concat([Buffer.from('302e020100300506032b657004220420', 'hex'), seed]), format: 'der', type: 'pkcs8' })
  const publicDer = createPublicKey(privateKey).export({ format: 'der', type: 'spki' })
  const publicBytes = publicDer.subarray(-32)
  const fingerprint = sha256(publicBytes)
  const enrollment: TunnelEnrollment = {
    schema: TUNNEL_ENROLLMENT_SCHEMA_V2, peer_id: config.peer_id, namespace: config.namespace,
    deployment_id: config.deployment_id, bus_id: config.bus_id, host_id: config.host_id, ordinal: config.ordinal,
    public_key_sha256: fingerprint, public_registry_key: `${config.public_registry_prefix}${config.peer_id}`, enrolled_revision: selected.revision,
    actor: input.admin.principal.subject_id, request_id: input.admin.request_id,
    digest_algorithm: 'hmac-sha256', audit_key_id: auditKey.keyId,
    reason_hmac_sha256: auditKey.digest('argument', { reason: input.admin.reason }),
  }
  // Validate/materialize locally before touching the global public-key registry.
  // Neither ordinary enrollment nor a missing grant rotates an existing Vault seed.
  await materializeTunnelSeed(config.materialized_file, seedB64)
  const state = new FileProjectionConsumerStateStore(config.consumer.state, config.consumer.state_key, {
    anchorPath: config.consumer.anchor, anchorKeyPath: config.consumer.anchor_key, allowBootstrap: false,
  })
  await state.enroll({ create: input.createConsumer })
  const commit = await mintConfig(input.resolver, input.peerId)
  if (commit.revision !== selected.revision || commit.digest !== selected.digest) throw new Error('tunnel_mint_policy_changed')
  authorizeRuntimeConfigAdmin(input.admin, config.deployment_id, TUNNEL_MINT_CAPABILITY)
  const outcome = await input.redis.send('EVAL', [ENROLL, '3',
    `${config.public_registry_prefix}${config.peer_id}`, tunnelEnrollmentKey(config.peer_id), `${tunnelKeyPrefix(config.deployment_id)}enrollment-audit`,
    publicBytes.toString('base64'), canonicalJson(enrollment), canonicalJson({
      schema: 'alloyium.mcp.tunnel.enrollment-audit.v2', peer: config.peer_id, host: config.host_id,
      actor: enrollment.actor, digest_algorithm: enrollment.digest_algorithm, audit_key_id: enrollment.audit_key_id,
      reason_hmac_sha256: enrollment.reason_hmac_sha256, request_id: enrollment.request_id,
      policy_revision: selected.revision, projection_sha256: selected.digest, public_key_fingerprint: publicFingerprint(fingerprint), reused_key: reused,
    }),
  ])
  if (outcome !== 'enrolled' && outcome !== 'reenrolled') throw new Error('tunnel_mint_registry_conflict')
  return { ok: true, peer_id: config.peer_id, public_key_fingerprint: publicFingerprint(fingerprint), revision: selected.revision, reused_key: reused, outcome }
}

/** Create once, preserve on re-enrollment, and reject a conflicting local seed. */
export async function materializeTunnelSeed(file: string, seed: string): Promise<void> {
  const parent = dirname(file)
  await mkdir(parent, { recursive: true, mode: 0o700 })
  if (await realpath(parent) !== parent) throw new Error('tunnel_mint_symlink_path')
  const parentStat = await stat(parent)
  if (!parentStat.isDirectory() || parentStat.mode & 0o077 || parentStat.uid !== process.getuid?.()) throw new Error('tunnel_mint_parent_invalid')
  let handle
  try { handle = await open(file, constants.O_WRONLY | constants.O_CREAT | constants.O_EXCL | constants.O_NOFOLLOW, 0o600) } catch (error: any) {
    if (error?.code !== 'EEXIST') throw new Error('tunnel_mint_materialization_failed')
    if (await readTunnelSecretFile(file) !== seed) throw new Error('tunnel_mint_local_key_conflict')
    return
  }
  try { await handle.writeFile(`${seed}\n`); await handle.sync() } finally { await handle.close() }
}

function vaultSeed(response: TunnelVaultResponse, requireVersion = false): string {
  if (response.status !== 200 && response.status !== 201) throw new Error('tunnel_vault_read_denied')
  if (requireVersion && !/^"[0-9a-f]{64}"$/.test(response.etag ?? '')) throw new Error('tunnel_vault_contract')
  const encoded = (response.body as Record<string, unknown>)?.password
  if (typeof encoded !== 'string') throw new Error('tunnel_vault_seed_invalid')
  const bytes = Buffer.from(encoded, 'base64')
  if (bytes.length !== 32 || bytes.toString('base64') !== encoded) throw new Error('tunnel_vault_seed_invalid')
  return encoded
}

function supportsAtomicCreation(body: unknown): boolean {
  const contract = (body as Record<string, any>)?.secret_write_contract
  return typeof (body as Record<string, any>)?.api_version === 'string'
    && contract?.version === 1 && contract?.create_only?.header === 'If-None-Match'
    && contract?.create_only?.value === '*' && contract?.compare_and_swap?.header === 'If-Match'
    && contract?.compare_and_swap?.value === 'strong-etag' && contract?.etag === 'opaque-random-256-bit'
    && contract?.precondition_failed_status === 412 && contract?.storage_transactions === 'interprocess-file-lock'
    && contract?.api_workers === 1
}

/** Preserve existing seeds and use verified atomic creation for a missing seed. */
export class VaultTunnelSeedStore implements TunnelSeedStore {
  constructor(private readonly accessFile: string, private readonly fetcher: typeof fetch = fetch) {}

  async loadOrCreate(config: TunnelMintConfig): Promise<{ seedB64: string; reused: boolean }> {
    const read = await readTunnelVaultEntry(config, this.accessFile, this.fetcher)
    if (read.status === 200) return { seedB64: vaultSeed(read), reused: true }
    if (read.status !== 404) throw new Error('tunnel_vault_read_denied')
    let capabilities: TunnelVaultResponse
    try { capabilities = await readTunnelVaultCapabilities(config, this.accessFile, this.fetcher) }
    catch { throw new Error('tunnel_vault_atomic_create_unavailable') }
    if (capabilities.status !== 200 || !supportsAtomicCreation(capabilities.body)) {
      throw new Error('tunnel_vault_atomic_create_unavailable')
    }
    const candidate = randomBytes(32).toString('base64')
    const created = await createTunnelVaultEntry(config, this.accessFile, candidate, this.fetcher)
    if (created.status === 201) {
      const winner = vaultSeed(created, true)
      if (winner !== candidate) throw new Error('tunnel_vault_contract')
      return { seedB64: winner, reused: false }
    }
    if (created.status !== 412) throw new Error('tunnel_vault_create_denied')
    const winner = await readTunnelVaultEntry(config, this.accessFile, this.fetcher)
    if (winner.status !== 200) throw new Error('tunnel_vault_read_denied')
    return { seedB64: vaultSeed(winner, true), reused: true }
  }
}
