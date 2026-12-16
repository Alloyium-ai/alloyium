import type { LocalReviewTools } from './codex_local_review_adapter.ts'
import { createHash } from 'node:crypto'
import type { CyberAccessProgram } from '../../codex-protocol/daybreak-0.160.0/v2/CyberAccessProgram.ts'
import type { TurnStartParams } from '../../codex-protocol/daybreak-0.160.0/v2/TurnStartParams.ts'
import type { LocalModelEndpoint } from './local_model_routing.ts'

export class SecurityReviewAdmissionError extends Error {}

export type SecurityReviewPolicy = {
  agent_id: string
  profile_id: string
  review_role: string
  model: string
  provider_id: string
  program: CyberAccessProgram
  requesters: string[]
  retry_error_infos: string[]
  fallback?: {
    endpoint: LocalModelEndpoint
    adapter: 'read-only-responses'
    read_only_tools: LocalReviewTools
    max_output_tokens: number
    max_response_bytes: number
    effort: 'none'
    timeout_ms: number
    max_input_bytes: number
    max_output_bytes: number
  }
}
const record = (v: unknown): Record<string, any> | null => v && typeof v === 'object' && !Array.isArray(v) ? v as Record<string, any> : null
const id = (v: unknown) => typeof v === 'string' && /^[a-z0-9][a-z0-9-]{0,63}$/.test(v)
const model = (v: unknown) => typeof v === 'string' && /^[A-Za-z0-9._:-]{1,128}$/.test(v) && !v.endsWith('-latest')
const bound = (v: unknown, min: number, max: number) => Number.isInteger(v) && Number(v) >= min && Number(v) <= max

/** Values come from an exact subject/target row in the verified startup projection. */
export function parseSecurityReviewPolicy(value: unknown): SecurityReviewPolicy {
  const p = record(value)
  if (!p || !id(p.agent_id) || !id(p.profile_id) || !id(p.review_role) || !model(p.model)
    || !id(p.provider_id) || p.program !== 'daybreakBlue' || !Array.isArray(p.requesters) || !p.requesters.length || !p.requesters.every(id)
    || !Array.isArray(p.retry_error_infos) || !p.retry_error_infos.every((v: unknown) => typeof v === 'string' && ['cyberPolicy','usageLimitExceeded'].includes(v))) {
    throw new Error('codex_security_review_policy_invalid')
  }
  let fallback: SecurityReviewPolicy['fallback']
  if (p.fallback != null) {
    const f = record(p.fallback), e = record(f?.endpoint)
    let url: URL
    try { url = new URL(e?.baseUrl) } catch { throw new Error('codex_security_review_fallback_invalid') }
    if (!f || !e || url.protocol !== 'http:' || !['127.0.0.1', '[::1]'].includes(url.hostname)
      || url.username || url.password || url.search || url.hash || !url.pathname.endsWith('/v1')
      || (e.label !== undefined && (typeof e.label !== 'string' || !/^[A-Za-z0-9_-]{1,64}$/.test(e.label)))
      || typeof e.id !== 'string' || !/^[A-Za-z0-9_]{1,48}$/.test(e.id) || !model(e.model) || e.wireApi !== 'responses'
      || !Array.isArray(e.efforts) || !e.efforts.length || !e.efforts.every((v: unknown) => ['none','low','medium','high','xhigh','max','ultra'].includes(String(v)))
      || !e.efforts.includes(f.effort) || !bound(f.timeout_ms, 1000, 3600000)
      || !bound(f.max_input_bytes, 1, 1048576) || !bound(f.max_output_bytes, 1, 1048576)) {
      throw new Error('codex_security_review_fallback_invalid')
    }
    if (f.adapter !== 'read-only-responses') throw new Error('codex_security_review_fallback_invalid')
    if (f.adapter === 'read-only-responses') {
      const t=record(f.read_only_tools)
      if(f.effort !== 'none' || !t || !bound(t.max_rounds,1,16) || !bound(t.max_tool_calls,1,32)
        || !bound(t.max_file_bytes,1,65536) || !bound(t.max_total_source_bytes,1,1048576) || !bound(t.max_files,1,256)
        || !Array.isArray(t.allowed_extensions) || !t.allowed_extensions.length || !t.allowed_extensions.every((v:unknown)=>typeof v==='string'&&/^\.[a-z0-9]{1,12}$/.test(v))
        || !Array.isArray(t.denied_segments) || !t.denied_segments.length || !t.denied_segments.every((v:unknown)=>typeof v==='string'&&/^[a-zA-Z0-9._-]{1,64}$/.test(v))
        || !bound(f.max_output_tokens,1,8192) || !bound(f.max_response_bytes,f.max_output_bytes,1048576)) throw new Error('codex_security_review_fallback_invalid')
    }
    fallback = { endpoint: { id: e.id, label: e.label ?? e.id, baseUrl: url.href.replace(/\/$/, ''), model: e.model, wireApi: 'responses', efforts: [...e.efforts] },
      adapter:f.adapter,read_only_tools:f.read_only_tools,max_output_tokens:f.max_output_tokens,max_response_bytes:f.max_response_bytes,
      effort: f.effort, timeout_ms: f.timeout_ms, max_input_bytes: f.max_input_bytes, max_output_bytes: f.max_output_bytes }
  }
  return { agent_id: p.agent_id, profile_id: p.profile_id, review_role: p.review_role, model: p.model, provider_id: p.provider_id, program: p.program,
    requesters: [...new Set<string>(p.requesters)], retry_error_infos: [...new Set<string>(p.retry_error_infos)], ...(fallback ? { fallback } : {}) }
}

export function securityReviewAdmission(job: Record<string, any>, context: {
  policy: SecurityReviewPolicy | null; agentId: string; profileId?: string; role?: string; from: string; signed: boolean; structured: boolean; model: string
}): { program: CyberAccessProgram; selected: boolean } {
  const intent = record(job.security_review)
  if (Object.hasOwn(job, 'cyberAccessProgram') || Object.hasOwn(job, 'access_programs') || Object.hasOwn(job, 'cyber_access_program') || Object.hasOwn(job, 'modelProvider') || Object.hasOwn(job, 'model_provider')) {
    throw new Error('codex_security_review_caller_override')
  }
  if (!intent) {
    if (Object.hasOwn(job, 'security_review')) throw new Error('codex_security_review_intent_invalid')
    return { program: 'standard', selected: false }
  }
  const p = context.policy, c = record(job.task_context)
  if (!p || !context.signed || !context.structured || context.agentId !== p.agent_id || context.profileId !== p.profile_id
    || context.role !== p.review_role || !p.requesters.includes(context.from) || context.model !== p.model
    || intent.program !== p.program || intent.purpose !== 'internal-security-review'
    || Object.keys(intent).some(k => !['program','purpose'].includes(k))
    || (job.model !== undefined && job.model !== p.model) || job.endpoint_id !== undefined
    || !c || c.review_role_key !== p.review_role || !['task.review_requested','internal.security_review'].includes(c.event_type)
    || (c.event_type === 'task.review_requested' && (!bound(c.review_request_id, 1, Number.MAX_SAFE_INTEGER) || !bound(c.task_id, 1, Number.MAX_SAFE_INTEGER)))
    || (c.event_type === 'internal.security_review' && c.internal_review !== true)
    || job.approval_policy !== 'never' || job.sandbox !== 'read-only') {
    throw new Error('codex_security_review_not_authorized')
  }
  return { program: p.program, selected: true }
}

/** Catalog metadata proves admission only. It does not prove the serving program. */
export function assertCyberModelEligibility(data: unknown[], selectedModel: string, program: CyberAccessProgram): void {
  const row = data.map(record).find(r => r?.model === selectedModel)
  if (!row || !Array.isArray(row.availableAccessPrograms?.cyber) || !row.availableAccessPrograms.cyber.includes(program)) {
    throw new SecurityReviewAdmissionError('codex_security_review_model_ineligible')
  }
}

export function cyberTurnSelection(program: CyberAccessProgram): Pick<TurnStartParams, 'cyberAccessProgram'> {
  return { cyberAccessProgram: program }
}
export function securityReviewExecutionContext(model: string, provider: string, program: CyberAccessProgram): string {
  return createHash('sha256').update(JSON.stringify({ model, provider, program })).digest('hex')
}
export function securityReviewReceipt(model: string, program: CyberAccessProgram, effectiveModel?: string) {
  return { requested_model: model, requested_program: program, effective_model: effectiveModel ?? null, effective_program: null, evidence: effectiveModel ? 'app-server-thread-model' : 'selector-sent' }
}
export function securityReviewRetryIdentity(agentId: string, jobId: string) {
  const hash = createHash('sha256').update(JSON.stringify([agentId, jobId])).digest('hex')
  return { original_job_id: jobId, retry_job_id: `security-review-local-${hash.slice(0,32)}`, key: `alloyium:security-review:retry:${hash}` }
}

export type ReviewRetryStore = { send(command: string, args: string[]): Promise<unknown> }
export type ReviewRetryResult = { text: string; status: string; timedOut: boolean; timeoutMs: number; error?: string; errorInfo?: string; effectiveModel?: string }

/** One durable claim prevents another request after process restart or concurrent redelivery. */
export async function runBoundedReviewFallback(input: {
  policy: SecurityReviewPolicy; agentId: string; jobId: string; selected: boolean; primary: ReviewRetryResult; prompt: string
  signal?: AbortSignal; stop: (cause: 'timeout' | 'cancelled') => void; store: ReviewRetryStore; run: (retryId: string, timeoutMs: number) => Promise<ReviewRetryResult>
}): Promise<{ result: ReviewRetryResult; localOutcome?: boolean; retry?: Record<string, unknown> }> {
  const f = input.policy.fallback
  if (!f || !input.selected || input.primary.timedOut || input.primary.status !== 'failed'
    || !input.primary.errorInfo || !input.policy.retry_error_infos.includes(input.primary.errorInfo)) return { result: input.primary }
  const identity = securityReviewRetryIdentity(input.agentId, input.jobId)
  const evidence: Record<string, unknown> = { original_job_id: identity.original_job_id, retry_job_id: identity.retry_job_id,
    attempt: 1, primary: { status: input.primary.status, error_info: input.primary.errorInfo, error: input.primary.error ?? null },
    requested_local_model: f.endpoint.model, effective_local_model: null }
  if (Buffer.byteLength(input.prompt) > f.max_input_bytes) return { result: input.primary, retry: { ...evidence, status: 'input-bound' } }
  const expires = performance.now() + f.timeout_ms
  let expired = false, stopped = false, phase = 'claim', executed = false
  const stop = (cause: 'timeout' | 'cancelled' = 'cancelled') => { if (!stopped) { stopped = true; try { input.stop(cause) } catch {} } }
  let timer: ReturnType<typeof setTimeout> | undefined
  let abort!: () => void
  const boundary = new Promise<never>((_, reject) => {
    abort = () => { stop(); reject(new Error('fallback_cancelled')) }
    timer = setTimeout(() => { expired = true; stop('timeout'); reject(new Error('fallback_timeout')) }, f.timeout_ms)
    input.signal?.addEventListener('abort', abort, { once: true })
  })
  // Attach a rejection handler even when cancellation precedes the first await.
  void boundary.catch(() => {})
  const check = () => {
    if (input.signal?.aborted) { stop(); throw new Error('fallback_cancelled') }
    if (expired || performance.now() >= expires) { expired = true; stop('timeout'); throw new Error('fallback_timeout') }
  }
  async function bounded<T>(operation: () => Promise<T>): Promise<T> {
    check()
    const value = await Promise.race([operation(), boundary])
    check()
    return value
  }
  try {
    const claim = await bounded(() => input.store.send('SET', [identity.key, JSON.stringify({ state: 'claimed', ...evidence }), 'NX']))
    if (claim !== 'OK') return { result: input.primary, retry: { ...evidence, status: 'already-attempted' } }
    phase = 'execution'
    const result = await bounded(() => { executed = true; return input.run(identity.retry_job_id, Math.max(1, Math.floor(expires - performance.now()))) })
    const completed = result.status === 'completed' && !result.timedOut && typeof result.text === 'string' && !!result.text.trim() && Buffer.byteLength(result.text) <= f.max_output_bytes
    const retry = { ...evidence, status: completed ? 'completed' : result.status === 'interrupted' ? 'cancelled' : 'failed', local_status: result.status,
      local_error_info: result.errorInfo ?? null, effective_local_model: completed ? result.effectiveModel ?? null : null }
    phase = 'settlement'
    // This records the attempt, not acceptance of the final gateway outcome.
    // A late acknowledgment stays durable and cannot authorize a second attempt.
    const saved = await bounded(() => input.store.send('SET', [identity.key, JSON.stringify({ state: 'attempt-finished', ...retry,
      status: completed ? 'local-completed-pending-commit' : retry.status }), 'XX']))
    if (saved !== 'OK') return { result: input.primary, retry: { ...retry, status: 'evidence-store-unavailable' } }
    return { result: completed || result.status === 'interrupted' ? result : input.primary,
      localOutcome: completed || result.status === 'interrupted', retry }
  } catch {
    const cancelled = input.signal?.aborted === true
    return { result: cancelled ? { text: '', status: 'interrupted', timedOut: false, timeoutMs: f.timeout_ms } : input.primary,
      localOutcome: cancelled && executed,
      retry: { ...evidence, status: cancelled ? 'cancelled' : expired || performance.now() >= expires ? 'deadline' : phase === 'claim' ? 'store-unavailable' : 'failed',
        phase, execution_started: executed, evidence_uncertain: phase === 'claim' || phase === 'settlement' } }
  } finally {
    clearTimeout(timer)
    input.signal?.removeEventListener('abort', abort)
  }
}

/** Check the configured model through the same loopback endpoint the local CLI will use. */
export async function probeReviewFallback(endpoint: LocalModelEndpoint, timeoutMs: number, fetcher: typeof fetch = fetch, signal?: AbortSignal): Promise<void> {
  const response = await fetcher(`${endpoint.baseUrl}/models`, { redirect: 'error', signal: signal ? AbortSignal.any([signal, AbortSignal.timeout(timeoutMs)]) : AbortSignal.timeout(timeoutMs) })
  if (!response.ok) throw new Error('codex_security_review_local_endpoint_unavailable')
  const body = await response.json() as any
  signal?.throwIfAborted()
  if (!Array.isArray(body?.data) || !body.data.some((row: any) => row?.id === endpoint.model)) throw new Error('codex_security_review_local_model_unavailable')
}
