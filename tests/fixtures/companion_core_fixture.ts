import evidenceSeed from '../../config/companion-lifecycle-evidence.seed.json'
import { clientSettingsSchema } from '../../src/companion/companion_runtime_config.ts'
import { publicFingerprint, type TunnelPolicy, type TunnelEnrollment } from '../../src/companion/tunnel_policy.ts'

export const fixtureShimTiming = { lease_ms: 60000, poll_ms: 50 }
export const fixtureSource = 'a'.repeat(40)
export const fixtureRoot = '/home/dev/.config/alloyium/companion'
export const fixtureSocket = '/home/dev/.run/alloyium/dev/companion-core'
export function dedicatedSettings() {
  const root = fixtureRoot
  return clientSettingsSchema.parse({ schema: 'alloyium.companion.client.v1', peer_id: 'companion-nodeb-1', source_sha: fixtureSource,
    package_dir: `/opt/alloyium/companion/${fixtureSource}`, control_plane: { base_url: 'https://api.openai.com',
      tunnel_id: `tunnel_${'a'.repeat(32)}`, access_file: `${root}/client/runtime-access`, max_inflight_requests: 2,
      poll_timeout: '10s', poll_deadline_guardrail: '1s' }, mcp: { connection_max_ttl: '5m', max_concurrent_requests: 2 },
    health_listen_addr: '127.0.0.1:18889', log_level: 'error', bootstrap_file: `${root}/peer/bootstrap.json`,
    profile_file: `${root}/client/profile.yaml`, evidence_file: `${root}/client/evidence.json`,
    lifecycle_file: `${root}/state/client/lifecycle.json`, pid_file: `${root}/client/client.pid`, temp_dir: `${root}/client/scratch`,
    lifecycle: { poll_ms: 50, drain_timeout_ms: 5000, evidence: evidenceSeed }, client_resources: { cpus: 0.5, memory_bytes: 268435456, pids_limit: 64 },
    core: { agent_id: 'a2a-core-companion-nodeb', bootstrap_file: `${root}/core/bootstrap.json`, signing_key_file: `${root}/core/signing.seed`,
      receiver: { signing_key_file: `${root}/peer/signing.seed`, key_cache_ttl_sec: 0, max_deliver: -1, nak_backoff_ms: 25 },
      private_dir: root, socket_dir: fixtureSocket, temp_dir: `${root}/core/scratch`, host_id: 'nodeb', user_id: 1000, group_id: 1000,
      cpus: 1, memory_bytes: 536870912, pids_limit: 128, stop_timeout_sec: 10, transport_auth: 'none',
      operations: { coreBeatMs: 5000, pendingInjectCap: 32, refreshIntervalMs: 250 } } })
}
export function dedicatedPolicy(publicKeySha = 'b'.repeat(64)): TunnelPolicy {
  return { schema: 'alloyium.mcp.tunnel.policy.v1', peer_id: 'companion-nodeb-1', namespace: 'companion',
    deployment_id: 'dev', bus_id: 'sample-bus-v1', host_id: 'nodeb', ordinal: 1, public_key_sha256: publicFingerprint(publicKeySha),
    enabled: true, writes_enabled: false, review_evidence: { code_review: publicFingerprint('1'.repeat(64)),
      security_review: publicFingerprint('2'.repeat(64)), qa: publicFingerprint('3'.repeat(64)) },
    tools: [{ name: 'a2a_peers' }, { name: 'a2a_peer_detail' }, { name: 'a2a_peer_capabilities' }],
    resources: [{ uri: 'a2a://peer/allowed', peer_id: 'allowed', name: 'Fixture read peer' }], peer_ids: ['allowed'],
    peer_export_fields: ['id', 'version', 'encryption'], limits: { catalog_poll_ms: 50, call_timeout_ms: 2000, inbox_wait_timeout_ms: 1000, max_inflight: 2,
      max_arguments_bytes: 4096, max_result_bytes: 8192, max_text_chars: 256, max_list_items: 10 },
    audit: { stream: 'alloyium:mcp:tunnel:dev:audit', read_failure: 'deny', digest: { key_id: 'fixture-audit', file: `${fixtureRoot}/audit/digest-key.json` } },
    confirmation: { max_age_ms: 5000, key_ids: [], actors: [] }, send: null, taskboard: null, job_sites: null }
}
export function dedicatedEnrollment(publicKeySha = 'b'.repeat(64)): TunnelEnrollment {
  return { schema: 'alloyium.mcp.tunnel.enrollment.v1', peer_id: 'companion-nodeb-1', namespace: 'companion', deployment_id: 'dev',
    bus_id: 'sample-bus-v1', host_id: 'nodeb', ordinal: 1, public_key_sha256: publicKeySha,
    public_registry_key: 'alloyium:a2a:pubkey:companion-nodeb-1', enrolled_revision: 1, actor: 'fixture',
    request_id: crypto.randomUUID(), reason_sha256: 'c'.repeat(64) }
}
