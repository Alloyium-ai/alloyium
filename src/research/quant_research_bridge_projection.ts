import { RedisClient } from 'bun'
import { createHash } from 'node:crypto'
import { RESEARCH_REVIEWER_PEER_ID } from './research_reviewer_peers.ts'
import { RESULTS_PEERS } from './research_results_peer.ts'
import { researchInstructionBundle } from './research_instruction_bundle.ts'
import { z } from 'zod'
import { bindDirectRequester, type RuntimeConfigResolver, type RuntimeConfigResolution } from '../runtime/runtime_config_plane.ts'
import { readTunnelSecretFile } from '../companion/tunnel_secret_file.ts'

export const RESEARCH_BRIDGE_KEY = 'quant-research.bridge.v1'
export const bridgeRedisKey = (peerId: string) => `alloyium:pi-a2a:config:${peerId}`
export const RESEARCH_BRIDGE_REDIS_KEY = bridgeRedisKey(RESEARCH_REVIEWER_PEER_ID)

/**
 * One managed Pi peer whose signed bridge entry a projector expands into the Pi bridge protocol.
 * The configuration key, artifact names and projector identity are protocol names of that peer.
 */
export type BridgePeer = { peerId: string; role: string; configKey: string; artifactPrefix: string; projector: string }
export const QUANT_BRIDGE_PEER: BridgePeer = { peerId: RESEARCH_REVIEWER_PEER_ID, role: 'quant-research',
  configKey: RESEARCH_BRIDGE_KEY, artifactPrefix: 'quant-reviewer', projector: 'quant-reviewer-publisher' }
export const RESULTS_BRIDGE_PEERS: BridgePeer[] = RESULTS_PEERS.peers.map(peer => ({ peerId: peer.peerId, role: peer.role,
  configKey: 'research-results.bridge.v1', artifactPrefix: peer.peerId, projector: peer.peerId + '-indexer' }))
export function bridgePeerForProjector(requesterId: string): BridgePeer {
  const peer = [QUANT_BRIDGE_PEER, ...RESULTS_BRIDGE_PEERS].find(item => item.projector === requesterId)
  if (!peer) throw new Error('research_bridge_identity')
  return peer
}
// Only this reserved peer's projection, audit and notification channel are writable.
export const BRIDGE_PROJECTION_SCRIPT = `
local head = redis.call('XREVRANGE', KEYS[2], '+', '-', 'COUNT', 1)
local rev, hash = 0, ''
if #head > 0 then
  local fields = head[1][2]
  for i=1,#fields,2 do
    if fields[i] == 'revision' then rev = tonumber(fields[i+1]) end
    if fields[i] == 'sha256' then hash = fields[i+1] end
  end
end
if ARGV[1] == 'revoke' then redis.call('DEL', KEYS[1]); redis.call('PUBLISH', KEYS[3], 'revoked'); return 'revoked' end
local incoming = tonumber(ARGV[1])
if not incoming or incoming < rev or (incoming == rev and hash ~= ARGV[2]) then return redis.error_reply('research_bridge_rollback') end
if incoming > rev then redis.call('XADD', KEYS[2], 'MAXLEN', 256, '*',
  'revision', ARGV[1], 'sha256', ARGV[2], 'actor', ARGV[3], 'reason', ARGV[4],
  'source', 'database', 'rollbackOf', ARGV[5]) end
redis.call('SET', KEYS[1], ARGV[6], 'PXAT', ARGV[7])
redis.call('PUBLISH', KEYS[3], ARGV[1])
return 'projected'`

type Send = (args: string[]) => Promise<unknown>
/** Expand existing signed metadata without putting credential names or opaque bodies in global config. */
export function researchBridgeValue(result: RuntimeConfigResolution, peer: BridgePeer = QUANT_BRIDGE_PEER): unknown {
  const value = result.value as any
  const source = /^forgejo:\/\/example-team\/example-agent@([a-f0-9]{40})#profile=([a-f0-9]{40})$/.exec(result.entry_provenance?.source_ref ?? '')
  const artifacts = result.artifact_digests
  const hash = (name: string) => {
    const digest = artifacts?.[name]
    if (!digest || !/^[a-f0-9]{64}$/.test(digest)) throw new Error('research_bridge_artifact_required')
    return digest
  }
  if (!source || !value?.shim || !value.session || value.session.role !== peer.role || value.secretFiles !== undefined
    || value.shim.sha256 !== undefined || value.shim.version !== undefined
    || ['soul', 'profileRevision', 'profileSha256', 'modelsSha256'].some(key => value.session[key] !== undefined)) throw new Error('research_bridge_reference_required')
  const files = z.object({ pi: z.literal('/run/secrets/pi-auth.json'), identity: z.literal('/run/secrets/peer-signing-key') }).strict().parse(value.files)
  const bundle = researchInstructionBundle(peer.peerId)
  const artifact = (kind: string) => hash(`${peer.artifactPrefix}-${kind}`)
  if (bundle.soulSha256 !== artifact('soul') || bundle.promptSha256 !== artifact('prompt')) throw new Error('research_bridge_documents_changed')
  const soul = bundle.bootstrap
  const profileSha256 = artifact('profile')
  if (createHash('sha256').update(soul).digest('hex') !== profileSha256) throw new Error('research_bridge_profile_changed')
  const { files: _files, ...config } = value
  return { ...config, shim: { ...value.shim, sha256: artifact('shim'), version: source[1] },
    secretFiles: { PI_AUTH_FILE: files.pi, A2A_SIGNING_KEY_FILE: files.identity },
    session: { ...value.session, soul, profileRevision: source[2], profileSha256, modelsSha256: artifact('models') } }
}
/** Project verified database authority into the existing Pi bridge protocol. */
export class ResearchBridgeProjection {
  constructor(private readonly read: () => Promise<RuntimeConfigResolution>, private readonly send: Send,
    private readonly now: () => number = Date.now, private readonly peer: BridgePeer = QUANT_BRIDGE_PEER) {}
  private busy = false
  private stopped = false
  start(): () => void {
    void this.refresh()
    const timer = setInterval(() => { void this.refresh() }, 10000)
    return () => { this.stopped = true; clearInterval(timer) }
  }
  async refresh(): Promise<boolean> {
    if (this.busy || this.stopped) return false
    this.busy = true
    const key = bridgeRedisKey(this.peer.peerId)
    const keys = [key, `${key}:audit`, `${key}:changed`]
    const invoke = (args: string[]) => this.send([BRIDGE_PROJECTION_SCRIPT, '3', ...keys, ...args])
    try {
      const result = await this.read(), c = result.value as any
      const ttl = Math.min(60000, (result.authoritative_until_ms ?? 0) - this.now())
      if (this.stopped || !result.found || result.stale || result.fallback || result.wildcard_match || result.source !== 'redis'
        || !Number.isSafeInteger(result.effective_revision) || !result.publication || ttl < 1000
        || !c || typeof c.enabled !== 'boolean' || c.identity?.agentId !== this.peer.peerId) {
        await invoke(['revoke']); return false
      }
      const expanded = researchBridgeValue(result, this.peer)
      const config = JSON.stringify(expanded)
      if (Buffer.byteLength(config) > 98304) throw new Error('research_bridge_size')
      const sha256 = createHash('sha256').update(config).digest('hex')
      const document = { revision: result.effective_revision, actor: result.publication.actor_id, reason: result.publication.reason,
        source: 'database', rollbackOf: result.rollback_of_revision ?? null, sha256, config: expanded }
      await invoke([String(document.revision), sha256, document.actor, document.reason, String(document.rollbackOf), JSON.stringify(document), String(Math.floor(Math.min(this.now() + 60000, result.authoritative_until_ms!)))])
      return true
    } catch {
      // Loss of transport still expires the last projection within its verified authority.
      try { await invoke(['revoke']) } catch {}
      return false
    } finally { this.busy = false }
  }
}

/** This private bootstrap contains connection identity and a scoped Vault credential reference. */
export async function openResearchBridgeProjection(path: string, resolver: RuntimeConfigResolver, requesterId: string) {
  const peer = bridgePeerForProjector(requesterId)
  const bootstrap = z.object({ redis_url: z.string(), credential_file: z.string().startsWith('/') }).strict()
    .parse(JSON.parse(await readTunnelSecretFile(path, 4096)))
  const address = new URL(bootstrap.redis_url)
  if (!['redis:', 'rediss:'].includes(address.protocol) || address.username || address.password || address.search || address.hash) throw new Error('research_bridge_address')
  const credential = z.object({ username: z.string().min(1), password: z.string().min(1) }).strict()
    .parse(JSON.parse(await readTunnelSecretFile(bootstrap.credential_file, 4096)))
  address.username = credential.username; address.password = credential.password
  const send: Send = async args => {
    const redis = new RedisClient(address.href, { connectionTimeout: 5000 })
    let timer: ReturnType<typeof setTimeout> | undefined
    try {
      return await Promise.race([redis.send('EVAL', args), new Promise<never>((_, reject) => {
        timer = setTimeout(() => { redis.close(); reject(new Error('research_bridge_deadline')) }, 5000)
      })])
    } finally { if (timer) clearTimeout(timer); redis.close() }
  }
  return new ResearchBridgeProjection(() => resolver.verifiedConfig({ requester: bindDirectRequester(requesterId),
    key: peer.configKey, target: peer.peerId, signal: AbortSignal.timeout(5000), deadlineRequired: true }), send, Date.now, peer)
}
