import { z } from 'zod'
import { bindDirectRequester, canonicalJson, type RuntimeConfigResolver } from '../runtime/runtime_config_plane.ts'
import { createHash } from 'node:crypto'
import { JOB_SITE_TOOLS, isJobSiteTool, jobSitePolicySchema } from '../access/job_site_policy.ts'
import { companionSendDelegationSchema, validateCompanionSend } from './companion_send.ts'
import { companionFleetScopeSchema } from './companion_fleet_policy.ts'
import { companionEventsPolicySchema } from './companion_events_policy.ts'

// Names, schemas and key namespaces below are the tunnel authorization protocol,
// not deployment defaults. No tool can be added by a wildcard or a model argument.
export const TUNNEL_POLICY_KEY = 'mcp.tunnel.policy'
export const TUNNEL_ENROLLMENT_SCHEMA = 'alloyium.mcp.tunnel.enrollment.v1'
export const TUNNEL_ENROLLMENT_SCHEMA_V2 = 'alloyium.mcp.tunnel.enrollment.v2'
export const TUNNEL_POLICY_SCHEMA = 'alloyium.mcp.tunnel.policy.v1'
export const TUNNEL_RECEIPT_SCHEMA = 'alloyium.mcp.tunnel.approval.v1'
export const TUNNEL_TOOL_NAMES = [
  'a2a_peers', 'a2a_peer_detail', 'a2a_peer_capabilities',
  'a2a-inbox-messages',
  'a2a_taskboard_recent_epics', 'a2a_taskboard_epic_tasks',
  'a2a_taskboard_get_task', 'a2a_taskboard_get_task_dependencies', 'a2a_send',
  ...JOB_SITE_TOOLS,
] as const
export type TunnelToolName = typeof TUNNEL_TOOL_NAMES[number]
export const PEER_EXPORT_FIELDS = ['id', 'name', 'version', 'encryption', 'features'] as const
export const TASK_EXPORT_FIELDS = ['id', 'project_id', 'epic_id', 'title', 'description', 'status', 'created_at', 'updated_at'] as const

// Agent IDs use the existing A2A wire grammar. Timer upper bound is the JS timer
// representation limit; integer IDs must be exactly representable in JSON.
const agent = z.string().regex(/^[a-z0-9-]{1,64}$/)
const token = z.string().regex(/^[a-z0-9][a-z0-9._-]{0,127}$/)
const positive = z.number().int().positive().max(Number.MAX_SAFE_INTEGER)
const timer = positive.max(2_147_483_647)
const digest = z.string().regex(/^[a-f0-9]{64}$/)
// Colon-separated SHA-256 is a public fingerprint representation. Keeping it
// distinct from opaque credential strings lets the existing config importer
// retain its secret-material guard without exemptions for arbitrary hashes.
const fingerprint = z.string().regex(/^(?:[a-f0-9]{2}:){31}[a-f0-9]{2}$/)
const unique = <T extends z.ZodType>(item: T) => z.array(item).refine(items => new Set(items).size === items.length)
const privatePath = z.string().refine(value => value.startsWith('/') && !/[\0\r\n]/.test(value)
  && !value.split('/').some(part => part === '.' || part === '..') && !value.includes('//'))

const enrollmentClaims = {
  peer_id: agent, namespace: agent,
  deployment_id: token, bus_id: token, host_id: agent, ordinal: positive,
  public_key_sha256: digest, public_registry_key: z.string().min(1).refine(value => !/[\0\r\n*?\[\]]/.test(value)), enrolled_revision: positive,
  actor: token, request_id: z.string().uuid(),
}
export const tunnelEnrollmentSchema = z.discriminatedUnion('schema', [
  z.strictObject({ ...enrollmentClaims, schema: z.literal(TUNNEL_ENROLLMENT_SCHEMA), reason_sha256: digest }),
  z.strictObject({ ...enrollmentClaims, schema: z.literal(TUNNEL_ENROLLMENT_SCHEMA_V2),
    digest_algorithm: z.literal('hmac-sha256'), audit_key_id: token, reason_hmac_sha256: digest }),
])
export type TunnelEnrollment = z.infer<typeof tunnelEnrollmentSchema>

const toolGrant = z.strictObject({ name: z.enum(TUNNEL_TOOL_NAMES) })
const resourceGrant = z.strictObject({ uri: z.string(), peer_id: agent, name: z.string().min(1) })
const review = z.strictObject({ code_review: fingerprint, security_review: fingerprint, qa: fingerprint })
const taskboard = z.strictObject({
  origin: z.string().refine(value => {
    try { const u = new URL(value); return u.protocol === 'https:' && u.origin === value && !u.username && !u.password } catch { return false }
  }),
  access_file: privatePath, lease_ttl_sec: positive, max_requests: positive,
  project_ids: unique(positive), epic_ids: unique(positive), task_ids: unique(positive),
  export_fields: unique(z.enum(TASK_EXPORT_FIELDS)),
})
export const tunnelPolicySchema = z.strictObject({
  schema: z.literal(TUNNEL_POLICY_SCHEMA), peer_id: agent, namespace: agent,
  deployment_id: token, bus_id: token, host_id: agent, ordinal: positive,
  public_key_sha256: fingerprint, enabled: z.boolean(), writes_enabled: z.boolean(),
  review_evidence: review.nullable(),
  tools: z.array(toolGrant), resources: z.array(resourceGrant),
  peer_ids: unique(agent), peer_export_fields: unique(z.enum(PEER_EXPORT_FIELDS)),
  peer_scope: companionFleetScopeSchema.optional(),
  events: companionEventsPolicySchema.optional(),
  limits: z.strictObject({
    catalog_poll_ms: timer, call_timeout_ms: timer, max_inflight: positive,
    inbox_wait_timeout_ms: timer.optional(),
    max_arguments_bytes: positive, max_result_bytes: positive,
    max_text_chars: positive, max_list_items: positive,
  }),
  audit: z.strictObject({ stream: z.string().min(1), read_failure: z.enum(['deny', 'allow-redacted-read']),
    digest: z.strictObject({ key_id: token, file: privatePath }) }),
  confirmation: z.strictObject({
    max_age_ms: timer, key_ids: unique(token), actors: unique(token),
  }),
  send: z.strictObject({
    delegation: companionSendDelegationSchema.optional(),
    recipients: unique(agent), message_types: unique(z.enum(['msg', 'request', 'reply'])),
    body_schema: z.string().min(1), body_max_bytes: positive,
    body_fields: z.record(z.string().regex(/^[a-z][a-z0-9_]*$/), z.strictObject({
      type: z.enum(['string', 'integer', 'boolean']), required: z.boolean(),
      values: unique(z.string()).nullable(), max_chars: positive.nullable(),
    })),
  }).nullable(),
  taskboard: taskboard.nullable(),
  job_sites: jobSitePolicySchema.nullable().optional(),
}).superRefine((policy, ctx) => {
  const fail = () => ctx.addIssue({ code: 'custom', message: 'invalid tunnel policy relationship' })
  if (policy.peer_id !== `${policy.namespace}-${policy.host_id}-${policy.ordinal}`) fail()
  if (policy.peer_scope && (policy.namespace !== 'companion' || policy.peer_scope.deployment_id !== policy.deployment_id
    || policy.peer_scope.bus_id !== policy.bus_id || !policy.review_evidence)) fail()
  if (policy.events && (policy.namespace !== 'companion' || !policy.review_evidence
    || !policy.tools.some(tool => tool.name === 'a2a-inbox-messages'))) fail()
  if (policy.tools.some(tool => tool.name === 'a2a-inbox-messages')
    && (!policy.limits.inbox_wait_timeout_ms || policy.limits.inbox_wait_timeout_ms >= policy.limits.call_timeout_ms)) fail()
  if (new Set(policy.tools.map(tool => tool.name)).size !== policy.tools.length) fail()
  if (new Set(policy.resources.map(resource => resource.uri)).size !== policy.resources.length) fail()
  if (policy.resources.some(resource => resource.uri !== tunnelPeerUri(resource.peer_id) || !policy.peer_ids.includes(resource.peer_id))) fail()
  if (!policy.audit.stream.startsWith(tunnelKeyPrefix(policy.deployment_id)) || /[\0\r\n*?\[\]]/.test(policy.audit.stream)) fail()
  if (policy.send?.delegation) {
    try { validateCompanionSend(policy as TunnelPolicy) } catch { fail() }
  } else if (policy.writes_enabled && (!policy.review_evidence || !policy.send || !policy.confirmation.actors.length)) fail()
  if (policy.send && ('schema' in policy.send.body_fields || Object.entries(policy.send.body_fields).some(([key, field]) =>
    ['confirmed', 'actor', 'approval', 'receipt', '__proto__', 'constructor'].includes(key)
    || (field.type === 'string' && field.max_chars === null)
    || (field.type !== 'string' && (field.max_chars !== null || field.values !== null))))) fail()
  if (policy.tools.some(tool => tool.name.startsWith('a2a_taskboard_')) && !policy.taskboard) fail()
  const credentials = policy.job_sites
  const credentialTools = policy.tools.some(tool => isJobSiteTool(tool.name))
  if (credentialTools && (!credentials || credentials.approval_mode === 'disabled')) fail()
  if (credentials && (credentials.owner_peer_id !== policy.peer_id || policy.namespace !== 'companion')) fail()
  if (credentials && credentials.approval_mode !== 'disabled'
    && (!policy.review_evidence || (credentials.approval_mode === 'receipt'
      && (!policy.confirmation.actors.length || !policy.confirmation.key_ids.length)))) fail()
})
export type TunnelPolicy = z.infer<typeof tunnelPolicySchema>
export type VerifiedTunnelPolicy = { value: TunnelPolicy; revision: number; sha256: string }
export type TunnelSession = { peerId: string; sessionId: string; deploymentId: string; busId: string; hostId: string }

export function tunnelKeyPrefix(deploymentId: string): string { return `alloyium:mcp:tunnel:${deploymentId}:` }
export function tunnelEnrollmentKey(peerId: string): string { return `alloyium:mcp:tunnel:enrollment:${peerId}` }
export function tunnelPeerUri(peerId: string): string { return `a2a://peer/${peerId}` }
export function sha256(value: string | Uint8Array): string { return createHash('sha256').update(value).digest('hex') }
export function argumentDigest(value: unknown): string { return sha256(canonicalJson(value)) }
export function publicFingerprint(hex: string): string { return hex.match(/../g)!.join(':') }

/** Read only current, signed store policy. Verified last-good and legacy grants cannot authorize a tunnel. */
export async function readTunnelPolicy(resolver: RuntimeConfigResolver | null | undefined, peerId: string): Promise<VerifiedTunnelPolicy> {
  if (!resolver) throw new Error('tunnel_projection_unavailable')
  const resolution = await resolver.verifiedConfig({ requester: bindDirectRequester(peerId), key: TUNNEL_POLICY_KEY, target: peerId })
  if (!resolution.found || resolution.stale || resolution.fallback || resolution.source !== 'redis'
    || resolution.migration_mode !== 'store' || resolution.wildcard_match
    || !resolution.effective_revision || !resolution.projection_sha256) throw new Error('tunnel_projection_unavailable')
  const parsed = tunnelPolicySchema.safeParse(resolution.value)
  if (!parsed.success || parsed.data.peer_id !== peerId) throw new Error('tunnel_policy_invalid')
  return { value: parsed.data, revision: resolution.effective_revision, sha256: resolution.projection_sha256 }
}

/** Pin the authenticated hello to the dedicated peer's permanent enrollment and live deployment claims. */
export function validateTunnelBinding(enrollment: TunnelEnrollment, session: TunnelSession, policy: TunnelPolicy): void {
  for (const [left, right] of [
    [session.peerId, enrollment.peer_id], [session.deploymentId, enrollment.deployment_id],
    [session.busId, enrollment.bus_id], [session.hostId, enrollment.host_id],
    [policy.peer_id, enrollment.peer_id], [policy.namespace, enrollment.namespace],
    [policy.deployment_id, enrollment.deployment_id], [policy.bus_id, enrollment.bus_id],
    [policy.host_id, enrollment.host_id], [policy.ordinal, enrollment.ordinal],
    [policy.public_key_sha256.replaceAll(':', ''), enrollment.public_key_sha256],
  ]) if (left !== right) throw new Error('tunnel_identity_mismatch')
  if (enrollment.peer_id !== `${enrollment.namespace}-${enrollment.host_id}-${enrollment.ordinal}`) throw new Error('tunnel_identity_mismatch')
}
