import { constants } from 'node:fs'
import { open } from 'node:fs/promises'
import evidence from '../config/companion-lifecycle-evidence.seed.json'
import { DEPLOYMENT_DEFINITIONS, LOCAL_COMPANION } from '../deployment_contract.ts'
import { emptyRuntimeConfigSnapshot, validateRuntimeConfigPublication } from '../src/runtime/runtime_config_plane.ts'
import { clientSettingsSchema, COMPANION_CLIENT_KEY, projectClientSettings } from '../src/companion/companion_runtime_config.ts'
import { sourceSha } from '../src/companion/companion_package.ts'
import { publicFingerprint, sha256, tunnelEnrollmentSchema, TUNNEL_POLICY_KEY } from '../src/companion/tunnel_policy.ts'
import { tunnelShimSettingsSchema, TUNNEL_SHIM_CONFIG_KEY } from '../src/companion/tunnel_shim_config.ts'
import { ROOT, SOCKET, PEER_ID, CORE_ID, localCompanionPolicy, parseReviews } from '../src/companion/companion_discovery.ts'

export { ROOT, SOCKET, PEER_ID, CORE_ID, AUDIT_KEY_ID } from '../src/companion/companion_discovery.ts'

/** Each input is a small regular file. Never interpret a line as an option, URL or path. */
async function input(path: string, max: number): Promise<string> {
  const file = await open(path, constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK)
  try {
    const info = await file.stat()
    if (!info.isFile() || !info.size || info.size > max) throw new Error('companion_input_invalid')
    const { buffer, bytesRead } = await file.read(Buffer.alloc(max + 1))
    if (bytesRead !== info.size) throw new Error('companion_input_changed')
    return buffer.toString('utf8', 0, bytesRead).replace(/\r?\n$/, '')
  } finally { await file.close() }
}

export async function companionProfile(peerPublicKeyB64: string, revision: number, recordedAt: string, requestId: string) {
  if (!LOCAL_COMPANION) throw new Error('companion_local_deployment_required')
  const source = sourceSha.parse(process.env.COMPANION_SOURCE_SHA)
  const peers = (await input('/input/peers', 64 * 66)).split(/\r?\n/)
  const tunnelId = await input('/input/tunnel-id', 64)
  const binary = `/opt/alloyium/companion/${source}/bin/a2a-shim`
  const digest = sha256(await Bun.file(binary).bytes())
  const reviews = JSON.parse(await input('/input/reviews.json', 1024).catch(error => {
    if (error.code === 'ENOENT') return '{}'
    throw error
  }))
  return buildCompanionProfile({ peerPublicKeyB64, revision, recordedAt, requestId, source, peers, tunnelId, digest, reviews })
}

export function buildCompanionProfile(input: {
  peerPublicKeyB64: string; revision: number; recordedAt: string; requestId: string
  source: string; peers: string[]; tunnelId: string; digest: string; reviews?: unknown
}) {
  const { peerPublicKeyB64, revision, recordedAt, requestId, source, peers, tunnelId, digest } = input
  const key = Buffer.from(peerPublicKeyB64, 'base64')
  if (key.length !== 32 || key.toString('base64') !== peerPublicKeyB64) throw new Error('companion_public_key_invalid')
  if (!Number.isSafeInteger(revision) || revision < 1) throw new Error('companion_revision_invalid')
  const definition = DEPLOYMENT_DEFINITIONS.dev
  const actor = 'companion-local-authority'
  const evidenceOfReview = parseReviews(input.reviews === undefined ? {} : input.reviews)
  const reason = 'Enroll a dedicated local Companion peer'
  const enrollment = tunnelEnrollmentSchema.parse({
    schema: 'alloyium.mcp.tunnel.enrollment.v1', peer_id: PEER_ID, namespace: 'companion',
    deployment_id: 'dev', bus_id: definition.busId, host_id: 'nodeb', ordinal: 1,
    public_key_sha256: sha256(key), public_registry_key: definition.namespace.A2A_PUBKEY_KEY_PREFIX + PEER_ID,
    enrolled_revision: 1, actor, request_id: requestId, reason_sha256: sha256(reason),
  })
  const policy = localCompanionPolicy(publicFingerprint(enrollment.public_key_sha256), peers, evidenceOfReview)
  const peerSeed = `${ROOT}/peer/key/signing.seed`
  const profile = clientSettingsSchema.parse({
    schema: 'alloyium.companion.client.v1', peer_id: PEER_ID,
    source_sha: source, package_dir: `/opt/alloyium/companion/${source}`,
    control_plane: { base_url: 'https://api.openai.com', tunnel_id: tunnelId,
      access_file: `${ROOT}/client/access/runtime-access`, max_inflight_requests: 2,
      poll_timeout: '30s', poll_deadline_guardrail: '5s' },
    mcp: { connection_max_ttl: '10m', max_concurrent_requests: 2 },
    health_listen_addr: '127.0.0.1:18889', log_level: 'error',
    bootstrap_file: `${ROOT}/peer/bootstrap.json`, profile_file: `${ROOT}/client/profile.yaml`,
    evidence_file: `${ROOT}/client/evidence.json`, lifecycle_file: `${ROOT}/state/client/lifecycle.json`,
    pid_file: `${ROOT}/client/client.pid`, temp_dir: `${ROOT}/client/scratch`,
    lifecycle: { poll_ms: 1000, drain_timeout_ms: 15000, evidence },
    client_resources: { cpus: 1, memory_bytes: 536870912, pids_limit: 128 },
    core: {
      agent_id: CORE_ID, bootstrap_file: `${ROOT}/core/bootstrap.json`,
      signing_key_file: `${ROOT}/core/signing.seed`, private_dir: ROOT, socket_dir: SOCKET,
      temp_dir: `${ROOT}/core/scratch`, host_id: 'nodeb', user_id: 1000, group_id: 1000,
      cpus: 1, memory_bytes: 536870912, pids_limit: 128, stop_timeout_sec: 30, transport_auth: 'none',
      ...(policy.send ? { transport_limits: { max_send_bytes: 16384 } } : {}),
      receiver: { signing_key_file: peerSeed, key_cache_ttl_sec: 0, max_deliver: -1, nak_backoff_ms: 1000 },
      operations: { coreBeatMs: 5000, pendingInjectCap: 32, refreshIntervalMs: 2000 },
    },
  })
  const shim = {
    schema: 'alloyium.mcp.tunnel.shim.v1', core_sock: `${SOCKET}/core.sock`, access_file: peerSeed,
    subscriptions: definition.silentSubsKey, lease_ms: 60000,
    artifact: { path: `alloyium:companion:${publicFingerprint(source)}`,
      sha256_fingerprint: publicFingerprint(digest), max_bytes: 16777216 },
    timers: { hello_timeout_ms: 5000, request_timeout_ms: 5000, mcp_request_timeout_ms: 15000,
      connect_timeout_ms: 5000, reconnect_min_ms: 250, reconnect_max_ms: 2500,
      ping_interval_ms: 5000, inbox_wait_grace_ms: 1000, inbox_wait_max_ms: 5000 },
    limits: { poll_ms: 1000, stdin_queue: 8, uds_queue: 8, max_pending: 8, max_message_bytes: 262144,
      max_header_bytes: 4096, reconnect_attempts: 5 },
    proto: { protocol_version: '1.0.14', a2a: { min: 1, max: 1 }, features: [],
      // Use the same public fingerprint format as the artifact. A raw short SHA can
      // decode as binary during credential checks and prevent an otherwise valid boot.
      app: { name: 'alloyium-companion', version: publicFingerprint(source.slice(0, 12)) } },
  }
  // Validate the transformed path without placing the raw commit in the signed configuration.
  tunnelShimSettingsSchema.parse(shim)
  const provenance = { actor_id: actor, recorded_at: recordedAt,
    reason: policy.send ? 'Enable reviewed peer messaging' : 'Enable peer discovery only' }
  const snapshot = emptyRuntimeConfigSnapshot('dev', provenance, {
    freshness: { authorization_stale_after_ms: 300000, configuration_stale_after_ms: 600000 },
    project_registry_mode: 'store',
  })
  snapshot.revision = revision
  snapshot.parent_revision = revision === 1 ? null : revision - 1
  snapshot.publication.request_id = requestId
  const entry = (entry_id: string, key: string, value: unknown) => ({
    entry_id, key, value, subject_pattern: PEER_ID, target_pattern: PEER_ID, provenance,
  })
  snapshot.config = [
    entry('client', COMPANION_CLIENT_KEY, projectClientSettings(profile)),
    entry('policy', TUNNEL_POLICY_KEY, policy),
    entry('shim', TUNNEL_SHIM_CONFIG_KEY, shim),
  ]
  if (validateRuntimeConfigPublication(snapshot).length) throw new Error('companion_publication_invalid')
  return { profile, enrollment, snapshot }
}
