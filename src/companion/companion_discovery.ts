import { z } from 'zod'
import { COMPANION_SEND_SCHEMA } from './companion_send.ts'
import { DEPLOYMENT_DEFINITIONS, LOCAL_COMPANION } from '../../deployment_contract.ts'
import { canonicalJson } from '../runtime/runtime_config_plane.ts'
import { tunnelKeyPrefix, tunnelPolicySchema, type TunnelPolicy } from './tunnel_policy.ts'

// These are logical container identities. Each Compose installation owns its own bus and keys.
export const ROOT = '/home/dev/.config/alloyium/companion'
export const SOCKET = '/home/dev/.run/alloyium/dev/companion-core'
export const PEER_ID = 'companion-nodeb-1'
export const CORE_ID = 'a2a-core-companion-nodeb'
export const AUDIT_KEY_ID = 'local-audit'

// The CLI hashes each approval artifact separately. One file cannot stand in for all reviews.
const fingerprint = z.string().regex(/^(?:[a-f0-9]{2}:){31}[a-f0-9]{2}$/)
const reviews = z.strictObject({ code_review: fingerprint, security_review: fingerprint, qa: fingerprint })
  .refine(value => new Set(Object.values(value)).size === 3)

export function parseReviews(value: unknown) {
  if (z.strictObject({}).safeParse(value).success) return null
  return reviews.parse(value)
}

/** The signed discovery grant contains exactly three reads on an explicit list of peer IDs. */
export function localCompanionPolicy(publicFingerprint: string, peers: string[], evidence: TunnelPolicy['review_evidence']): TunnelPolicy {
  if (peers.length < 1 || peers.length > 64) throw new Error('companion_peer_count')
  const discovery = tunnelPolicySchema.parse({
    schema: 'alloyium.mcp.tunnel.policy.v1', peer_id: PEER_ID, namespace: 'companion',
    deployment_id: 'dev', bus_id: DEPLOYMENT_DEFINITIONS.dev.busId, host_id: 'nodeb', ordinal: 1,
    public_key_sha256: publicFingerprint, enabled: true, writes_enabled: false, review_evidence: null,
    tools: [{ name: 'a2a_peers' }, { name: 'a2a_peer_detail' }, { name: 'a2a_peer_capabilities' }],
    resources: [], peer_ids: peers, peer_export_fields: ['id', 'version', 'encryption', 'features'],
    limits: { catalog_poll_ms: 2000, call_timeout_ms: 10000, max_inflight: 2,
      max_arguments_bytes: 4096, max_result_bytes: 65536, max_text_chars: 256, max_list_items: 64 },
    audit: { stream: `${tunnelKeyPrefix('dev')}audit`, read_failure: 'deny',
      digest: { key_id: AUDIT_KEY_ID, file: `${ROOT}/audit/digest-key.json` } },
    confirmation: { max_age_ms: 5000, key_ids: [], actors: [] },
    send: null, taskboard: null, job_sites: null,
  })
  if (evidence === null) return discovery
  return tunnelPolicySchema.parse({
    ...discovery, review_evidence: reviews.parse(evidence), writes_enabled: true,
    tools: [...discovery.tools, { name: 'a2a-inbox-messages' }, { name: 'a2a_send' }],
    limits: { ...discovery.limits, max_arguments_bytes: 16384, inbox_wait_timeout_ms: 5000 },
    send: {
      recipients: peers, message_types: ['msg', 'request', 'reply'], body_schema: COMPANION_SEND_SCHEMA,
      body_max_bytes: 4096, body_fields: {},
      delegation: { schema: 'alloyium.mcp.tunnel.send-delegation.v1', owner_peer_id: PEER_ID, delegation_actor: PEER_ID },
    },
  })
}

/**
 * Check this on both sides of the socket after verifying signature, freshness and enrollment.
 * Fail closed on new policy fields, changed limits, new tools or a different deployment.
 * The managed service retains its review requirement. Local messaging additionally
 * requires three distinct review digests and exactly the discovery allowlist.
 */
export function companionActivationAllowed(policy: TunnelPolicy): boolean {
  if (!policy.enabled) return true
  if (!LOCAL_COMPANION) return !!policy.review_evidence
  try {
    return canonicalJson(policy) === canonicalJson(localCompanionPolicy(
      policy.public_key_sha256, policy.peer_ids, policy.review_evidence))
  } catch { return false }
}
