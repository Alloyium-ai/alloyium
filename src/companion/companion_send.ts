import { z } from 'zod'
import type { TunnelPolicy } from './tunnel_policy.ts'
import { isValidCwdRef } from '../codex/codex_build_authz.ts'
import { throwIfTunnelAborted } from './tunnel_abort.ts'
import { fleetPeerId, hasFleetScope } from './companion_fleet_policy.ts'

export const COMPANION_SEND_SCHEMA = 'alloyium.companion.peer-message.v1'
export const companionSendDelegationSchema = z.strictObject({
  schema: z.literal('alloyium.mcp.tunnel.send-delegation.v1'),
  owner_peer_id: z.string().regex(/^companion-[a-z0-9-]+-[1-9][0-9]*$/),
  delegation_actor: z.string().regex(/^companion-[a-z0-9-]+-[1-9][0-9]*$/),
})

export function companionSendArguments(policy: TunnelPolicy): z.ZodType {
  return z.strictObject({
    to: (hasFleetScope(policy) ? fleetPeerId : z.enum(policy.send!.recipients as [string, ...string[]]))
      .describe('A registered peer on the granted dev fleet bus.'),
    type: z.enum(policy.send!.message_types as ['msg' | 'request' | 'reply', ...Array<'msg' | 'request' | 'reply'>])
      .describe('msg gives context and does not wake Codex. request asks for an answer or action.'),
    message: z.string().min(1).max(policy.send!.body_max_bytes)
      .describe('The complete message text or native request body.'),
    operation_id: z.string().uuid().regex(/^[0-9a-f-]+$/).describe('A new lowercase UUID for one intended message. Reuse this UUID after an uncertain result; never retry with a new UUID.'),
    corr: z.string().min(1).max(128).optional().describe('The request envelope id for a correlated reply.'),
    thread: z.string().max(128).optional(), ttl_ms: z.number().int().min(1000).optional(),
    direct_encryption: z.enum(['off', 'opportunistic', 'required']).optional(),
    request_mode: z.enum(['auto', 'raw']).optional().describe('auto uses the advertised Codex session route. raw sends the native body unchanged.'),
    attrs: z.record(z.string(), z.string()).optional(),
  }).superRefine((args, ctx) => {
    if (args.type === 'reply' && !args.corr || args.type !== 'reply' && args.corr)
      ctx.addIssue({ code: 'custom', message: 'invalid reply correlation' })
  })
}

/** A model argument never creates this authority. Only the verified policy does. */
export function validateCompanionSend(policy: TunnelPolicy): void {
  const send = policy.send, authority = send?.delegation
  if (!send || !authority || policy.namespace !== 'companion'
    || authority.owner_peer_id !== policy.peer_id || authority.delegation_actor !== policy.peer_id
    || !hasFleetScope(policy) && !send.recipients.length || send.recipients.some(peer => !/^[a-z0-9-]{1,64}$/.test(peer))
    || !send.message_types.length || send.message_types.some(type => !['msg', 'request', 'reply'].includes(type))
    || send.body_schema !== COMPANION_SEND_SCHEMA || Object.keys(send.body_fields).length
    || policy.confirmation.actors.length || policy.confirmation.key_ids.length
    || !policy.writes_enabled || !policy.review_evidence) throw new Error('tunnel_send_delegation_invalid')
}

export function validateCompanionMessage(args: Record<string, unknown>, policy: TunnelPolicy): void {
  validateCompanionSend(policy)
  if (!companionSendArguments(policy).safeParse(args).success) throw new Error('tunnel_arguments_invalid')
  const message = String(args.message)
  if (!message.trim() || Buffer.byteLength(message) > policy.send!.body_max_bytes) throw new Error('tunnel_arguments_invalid')
}

type PeerChannel = { isRegisteredPeer?(agentId: string): Promise<boolean>; callTool(name: string, args: Record<string, unknown>,
  control?: { beforePublish(): Promise<void>; signal: AbortSignal }): Promise<unknown> }
function decode(value: unknown): Record<string, any> {
  const raw = value as any
  try {
    const result = raw?.content?.length === 1 && raw.content[0].type === 'text' ? JSON.parse(raw.content[0].text) : raw
    if (!raw?.isError && result?.ok === true) return result
  } catch {}
  throw new Error('tunnel_recipient_unavailable')
}

const NATIVE_SEND_ERRORS = new Set([
  'a2a_disabled', 'public_local_live_config_required', 'bad_recipient', 'self_send', 'bad_body',
  'body_too_large', 'bad_type', 'bad_corr', 'bad_thread', 'bad_ttl', 'bad_direct_encryption',
  'bad_requires_features', 'bad_attrs', 'reserved_attr', 'rate_limited', 'peer_feature_unsupported',
  'direct_encryption_unavailable', 'direct_encryption_failed', 'sign_failed', 'subject_denied', 'publish_failed',
])

export class CompanionNativeSendError extends Error {
  constructor(code: string) {
    if (!NATIVE_SEND_ERRORS.has(code)) throw new Error('tunnel_downstream_error')
    super(`tunnel_native_send_${code}`)
  }
}

/** Export fixed native send codes while withholding details, bodies and credential material. */
function checkNativeSendResult(value: unknown): unknown {
  const raw = value as any
  let result: any = raw
  if (Array.isArray(raw?.content)) {
    if (raw.content.length !== 1 || raw.content[0]?.type !== 'text') return value
    try { result = JSON.parse(raw.content[0].text) } catch { return value }
  }
  if (result?.ok === false && typeof result.error === 'string' && NATIVE_SEND_ERRORS.has(result.error)) {
    throw new CompanionNativeSendError(result.error)
  }
  return value
}

/** Use the authenticated channel's signer and publish path. Never copy a caller identity. */
export async function dispatchCompanionSend(channel: PeerChannel, args: Record<string, unknown>, policy: TunnelPolicy,
  signal: AbortSignal, revalidate?: () => Promise<void>): Promise<unknown> {
  validateCompanionMessage(args, policy)
  throwIfTunnelAborted(signal)
  if (hasFleetScope(policy) && !await channel.isRegisteredPeer?.(String(args.to))) throw new Error('tunnel_recipient_unregistered')
  const caps = decode(await channel.callTool('a2a_peer_capabilities', { agent_id: args.to }))
  const features = caps.features ?? caps.protocol?.features
  if (caps.agent_id !== args.to || !caps.protocol_version || !Array.isArray(features)
    || !['a2a.envelope.v1', 'a2a.direct.jetstream.v1', 'a2a.sign.ed25519.v1'].every(feature => features.includes(feature))) {
    throw new Error('tunnel_recipient_unsupported')
  }
  const text = String(args.message)
  let body = text
  // Prefer the advertised Codex session route when both supported routes exist.
  const codexRequest = args.type === 'request' && args.request_mode !== 'raw' && features.includes('codex.realtime-session.v1')
  if (codexRequest) {
    const admission = caps.execution_policy?.admission
    if (admission?.ready !== true || admission.default_state !== 'one' || !isValidCwdRef(admission.cwd_ref)) {
      throw new Error('tunnel_recipient_unavailable')
    }
    const session = `companion:${policy.peer_id}:${args.to}`
    body = JSON.stringify({ schema: 'codex.session.input.v1', session_id: session, thread_key: session,
      event_id: args.operation_id, input: [{ type: 'text', text }], mode: 'auto', cwd_ref: admission.cwd_ref })
  }
  await revalidate?.()
  throwIfTunnelAborted(signal)
  const result = await channel.callTool('a2a_send', { to: args.to, type: args.type, body,
    ...(args.corr ? { corr: args.corr } : {}), ...(args.thread ? { thread: args.thread } : {}),
    ...(args.ttl_ms ? { ttl_ms: args.ttl_ms } : {}),
    ...(args.direct_encryption ? { direct_encryption: args.direct_encryption } : {}), ...(args.attrs ? { attrs: args.attrs } : {}),
    requires_features: codexRequest ? ['codex.realtime-session.v1'] : ['a2a.envelope.v1'] },
    { signal, beforePublish: async () => {
      await revalidate?.()
      throwIfTunnelAborted(signal)
      if (hasFleetScope(policy) && !await channel.isRegisteredPeer?.(String(args.to))) throw new Error('tunnel_recipient_unregistered')
    } })
  return checkNativeSendResult(result)
}
