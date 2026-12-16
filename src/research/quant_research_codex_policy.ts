import { createHash } from 'node:crypto'
import { z } from 'zod'
import { bindDirectRequester, type RuntimeConfigResolver } from '../runtime/runtime_config_plane.ts'
import { researchInstructionBundle } from './research_instruction_bundle.ts'
import { RESEARCH_CODEX_PEER_ID } from './research_reviewer_peers.ts'

export const RESEARCH_CODEX_KEY = 'quant-research.codex.v1'
export const researchCodexSchema = z.object({
  enabled: z.literal(true), peerId: z.literal(RESEARCH_CODEX_PEER_ID),
  operators: z.array(z.string().regex(/^[a-z0-9-]{1,64}$/)).min(1).max(16),
  requesters: z.array(z.string().regex(/^[a-z0-9-]{1,64}$/)).min(1).max(16).optional(),
  cwd: z.string().startsWith('/').refine(value => !value.split('/').includes('..')),
  maxInputBytes: z.number().int().min(128).max(65536),
  maxReplyBytes: z.number().int().min(1024).max(32768),
  recoveryIntervalMs: z.number().int().min(1000).max(60000),
  rpcTimeoutMs: z.number().int().min(1000).max(60000),
}).strict().refine(value => !value.requesters || value.operators.every(operator => value.requesters!.includes(operator)), 'research_operators_require_request_access')
export type ResearchCodexPolicy = z.infer<typeof researchCodexSchema>
export async function readResearchCodexPolicy(resolver: RuntimeConfigResolver, requester: string) {
  if (requester !== RESEARCH_CODEX_PEER_ID) throw new Error('research_codex_identity_required')
  const result = await resolver.verifiedConfig({ requester: bindDirectRequester(requester), key: RESEARCH_CODEX_KEY,
    target: requester, signal: AbortSignal.timeout(5000), deadlineRequired: true })
  if (!result.found || result.stale || result.fallback || result.wildcard_match || result.source !== 'redis') throw new Error('research_codex_configuration_required')
  const bundle = researchInstructionBundle(RESEARCH_CODEX_PEER_ID)
  for (const [key, expected] of Object.entries({ 'quant-codex-soul': bundle.soulSha256, 'quant-codex-prompt': bundle.promptSha256,
    'quant-codex-bootstrap': bundle.bootstrapSha256, 'quant-codex-profile': bundle.profileRevision })) {
    if (result.artifact_digests?.[key] !== expected) throw new Error('research_codex_instruction_artifacts_required')
  }
  return researchCodexSchema.parse(result.value)
}
/** These controls apply only to the dedicated research process. User input cannot replace them. */
export function researchCodexConfig() {
  return { features: { shell_tool: false, unified_exec: false, shell_snapshot: false, apply_patch_freeform: false,
    apps: false, multi_agent: false, js_repl: false, browser_use: false }, web_search: 'disabled',
    tools: { request_user_input: false }, project_doc_max_bytes: 0 }
}
export function researchCodexConfigArgs(): string[] {
  const args: string[] = []
  for (const [key, value] of Object.entries(researchCodexConfig())) {
    if (typeof value === 'object') for (const [child, item] of Object.entries(value)) args.push('-c', `${key}.${child}=${JSON.stringify(item)}`)
    else args.push('-c', `${key}=${JSON.stringify(value)}`)
  }
  return args
}
export type PendingResearchRequest = { id: string; operator: string; conversation: string; body: string }
/** Only canonical text inputs enter the model. Transport fields and model settings never do. */
export function researchRequestText(request: PendingResearchRequest, policy: ResearchCodexPolicy): string {
  if (!(policy.requesters ?? policy.operators).includes(request.operator) || !request.id || !request.conversation || request.conversation.length > 512 || /[\x00-\x1f\x7f]/.test(request.conversation)
    || Buffer.byteLength(request.body) > policy.maxInputBytes) throw new Error('research_request_denied')
  let value: any
  try { value = JSON.parse(request.body) } catch { return request.body }
  if (value?.schema === 'alloyium.quant-research.decision.v1' && !policy.operators.includes(request.operator)) throw new Error('research_decision_operator_required')
  if (value?.schema === 'alloyium.quant-research.decision.v1') return 'Report the recorded operator decision and its exact plan. Approval only comes from the verified core decision record.'
  if (value?.schema !== 'codex.session.input.v1' || !Array.isArray(value.input) || value.input.length < 1
    || value.input.some((item: any) => item?.type !== 'text' || typeof item.text !== 'string')) throw new Error('research_input_schema_denied')
  const allowed = new Set(['schema', 'input', 'session_id', 'thread_key', 'mode', 'reply_to', 'stream_topic', 'sandbox', 'approval_policy', 'cwd'])
  if (Object.keys(value).some(key => !allowed.has(key))) throw new Error('research_input_override_denied')
  return value.input.map((item: any) => item.text).join('\n')
}
export function researchThreadKey(request: PendingResearchRequest): string {
  return RESEARCH_CODEX_PEER_ID + ':' + createHash('sha256').update(JSON.stringify([request.operator, request.conversation])).digest('hex')
}

export function researchConversationId(request: PendingResearchRequest): string {
  return /^[a-zA-Z0-9_-]{1,128}$/.test(request.conversation) ? request.conversation
    : 'review_' + createHash('sha256').update(JSON.stringify([request.operator, request.conversation])).digest('hex')
}


/** The dedicated peer uses the native core boundary only. Environment fallbacks cannot widen it. */
export function assertResearchCodexStartupScope(env: Record<string, string | undefined>) {
  const truth = (value: string | undefined) => value === '1' || value === 'true'
  if (env.A2A_AGENT_ID !== RESEARCH_CODEX_PEER_ID || env.CODEX_AGENT_ROLE !== 'quant-research'
    || env.CODEX_AGENT_PROFILE_ID !== 'quant-research' || !truth(env.CODEX_AGENT_PROFILE_REQUIRED)
    || !['0', 'false'].includes(env.CODEX_GW_ALLOW_WRITE ?? '') || !truth(env.CODEX_GW_ENABLE_A2A_TOOLS)
    || env.CODEX_GW_A2A_TOOLS_MODE !== 'shim' || !truth(env.CODEX_GW_A2A_TOOLS_REQUIRED)
    || env.CODEX_GW_CODEX_SANDBOX !== 'read-only' || env.CODEX_GW_WORKSPACE_WRITE_CODEX_SANDBOX !== 'read-only'
    || env.CODEX_LOCAL_MODEL_ID || env.A2A_LOCAL_MODEL_ROUTING_ENABLED) throw new Error('research_codex_startup_scope_denied')
}
