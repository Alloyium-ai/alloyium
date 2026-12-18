import { isValidCwdRef } from '../codex/codex_build_authz.ts'

export type PortalSendType = 'msg' | 'request' | 'reply'
export type PortalSendMode = 'chat' | 'session' | 'job' | 'one-off'
export type PortalDirectEncryptionMode = 'off' | 'opportunistic' | 'required'

export type PortalSendArgs =
  & { to: string; body: string; type: PortalSendType }
  & Partial<{ thread: string; corr: string; ttl_ms: number; direct_encryption: PortalDirectEncryptionMode }>

export type PortalSendBuildResult =
  | { ok: true; args: PortalSendArgs; sendMode: PortalSendMode; chatContext: string | null }
  | { ok: false; error: string }

const SEND_TYPES = new Set<PortalSendType>(['msg', 'request', 'reply'])
const SEND_MODES = new Set<PortalSendMode>(['chat', 'session', 'job', 'one-off'])
const DIRECT_ENCRYPTION_MODES = new Set<PortalDirectEncryptionMode>(['off', 'opportunistic', 'required'])
const CODEX_JOB_RECIPIENTS = [
  /^codex-gw(?:-\d+)?$/,
  /^codex-[a-z0-9-]+$/,
  /^codex-gw-sub-[a-z0-9-]+$/,
  /^host-ops-gw(?:-[a-z0-9-]+)?$/,
]
const CODEX_SESSION_RECIPIENTS = [
  /^agent-\d+$/,
  ...CODEX_JOB_RECIPIENTS,
]
const HOST_OPS_RE = /^host-ops-gw(?:-[a-z0-9-]+)?$/
const LOCAL_HOST_OPS_RE = /^host-ops-gw$/
const CODEX_SESSION_INPUT_SCHEMA = 'codex.session.input.v1'
const CODEX_SESSION_READY_SCHEMA = 'codex.session.ready.v1'
const CODEX_SESSION_EVENT_SCHEMA = 'codex.session.event.v1'
const CODEX_TURN_STARTED_SCHEMA = 'codex.turn.started.v1'
const CODEX_TURN_COMPLETED_SCHEMA = 'codex.turn.completed.v1'
const CODEX_TURN_FAILED_SCHEMA = 'codex.turn.failed.v1'
const CODEX_TURN_INTERRUPTED_SCHEMA = 'codex.turn.interrupted.v1'
const AGENT_SESSION_CWD = '/workspaces'

export function normalizePortalRecipient(value: unknown): string | null {
  if (typeof value !== 'string') return null
  const raw = value.trim()
  if (!raw) return null
  if (raw.startsWith('@')) return raw.slice(1).trim().toLowerCase() || null
  if (raw.startsWith('#')) {
    const topic = raw.slice(1).trim().toLowerCase()
    return topic ? `topic:${topic}` : null
  }
  if (raw.toLowerCase().startsWith('topic:')) {
    const topic = raw.slice('topic:'.length).trim().toLowerCase()
    return topic ? `topic:${topic}` : null
  }
  return raw.toLowerCase()
}

export function isSelfPortalRecipient(recipient: unknown, portalAgentId: string): boolean {
  const to = normalizePortalRecipient(recipient)
  const self = normalizePortalRecipient(portalAgentId)
  return !!to && !!self && to === self
}

export function buildPortalSendArgs(input: unknown): PortalSendBuildResult {
  if (!input || typeof input !== 'object' || Array.isArray(input)) return { ok: false, error: 'bad_request' }
  const o = input as Record<string, unknown>
  const to = normalizePortalRecipient(o.to)
  if (!to) return { ok: false, error: 'bad_recipient' }

  const body = typeof o.body === 'string' ? o.body : ''
  if (!body.trim()) return { ok: false, error: 'empty_body' }

  const type = (typeof o.type === 'string' ? o.type : 'msg') as PortalSendType
  if (!SEND_TYPES.has(type)) return { ok: false, error: 'bad_type' }

  const sendMode = normalizePortalSendMode(o.send_mode ?? o.sendMode)
  if (!sendMode) return { ok: false, error: 'bad_send_mode' }

  const chatContext = normalizeChatContext(o.chat_context ?? o.chatContext)
  if (chatContext === undefined) return { ok: false, error: 'bad_chat_context' }

  const args: PortalSendArgs = { to, body, type }
  if (typeof o.thread === 'string' && o.thread.trim()) args.thread = o.thread.trim()

  if (type === 'reply') {
    if (typeof o.corr !== 'string' || !o.corr.trim()) return { ok: false, error: 'bad_corr' }
    args.corr = o.corr.trim()
  } else if (o.corr != null) {
    return { ok: false, error: 'bad_corr' }
  }

  if (o.ttl_ms != null) {
    if (typeof o.ttl_ms !== 'number' || !Number.isInteger(o.ttl_ms)) return { ok: false, error: 'bad_ttl' }
    args.ttl_ms = o.ttl_ms
  }

  const directEncryption = normalizePortalDirectEncryptionMode(o.direct_encryption ?? o.directEncryption)
  if (directEncryption === undefined) return { ok: false, error: 'bad_direct_encryption' }
  if (directEncryption) args.direct_encryption = directEncryption

  return { ok: true, args, sendMode, chatContext }
}

function writeRequest(text: string): Record<string, any> | null {
  try {
    const body = JSON.parse(text)
    if (!['codex.job.request.v1', 'codex.session.input.v1'].includes(body?.schema)) return null
    return ['workspace-write', 'danger-full-access'].includes(String(body.sandbox ?? '')) ? body : null
  } catch {
    return null
  }
}

function withCwdRef(body: Record<string, any>, cwdRef: string): string {
  const outbound: Record<string, any> = { ...body, cwd_ref: cwdRef }
  delete outbound.cwd
  return JSON.stringify(outbound)
}

/** Size the wrapped request before queueing. The target supplies its selector at publish time. */
export function portalSendBodyBytes(text: string): number {
  const body = writeRequest(text)
  if (!body) return Buffer.byteLength(text, 'utf8')
  // Reserve the longest valid selector unless the request already pins one.
  const ref = isValidCwdRef(body.cwd_ref) ? body.cwd_ref : 'x'.repeat(96)
  return Buffer.byteLength(withCwdRef(body, ref), 'utf8')
}

/** Replace a portal-local cwd with the selected target's path-free admission selector. */
export function bindPortalTargetCwdRef(
  args: Record<string, any>,
  capabilities: Record<string, any>,
): { ok: true; args: Record<string, any> } | { ok: false; error: string } {
  const body = writeRequest(String(args.body ?? ''))
  if (!body) return { ok: true, args }
  if (capabilities?.ok !== true || (body.schema === 'codex.job.request.v1' && capabilities?.can_accept_jobs !== true)) {
    return { ok: false, error: 'target_not_ready' }
  }
  const admission = capabilities?.execution_policy?.admission
  const cwdRef = admission?.ready === true && admission?.default_state === 'one' && isValidCwdRef(admission?.cwd_ref)
    ? admission.cwd_ref
    : null
  if (!cwdRef) return { ok: false, error: 'target_selector_unavailable' }
  if (body.cwd_ref && body.cwd_ref !== cwdRef) return { ok: false, error: 'target_selector_conflict' }
  return { ok: true, args: { ...args, body: withCwdRef(body, cwdRef) } }
}

export function isDirectPortalRequest(args: PortalSendArgs, mode: PortalSendMode, peers: ReadonlySet<string>): boolean {
  return (mode === 'chat' || mode === 'one-off') && args.type === 'request'
    && peers.has(args.to) && !isJsonObjectWithCodexSchema(args.body)
}

export function wrapPlainCodexRequest(args: PortalSendArgs, jobId: string, opts: { threadKey?: string | null; cwd?: string | null; force?: boolean; sandbox?: string | null; approvalPolicy?: string | null; replyTo?: string | null } = {}): PortalSendArgs {
  if (args.type !== 'request' || args.to.startsWith('topic:') || (!opts.force && !isCodexJobRecipient(args.to)) || isJsonObjectWithSchema(args.body, 'codex.job.request.v1')) return args
  return {
    ...args,
    body: JSON.stringify({
      schema: 'codex.job.request.v1',
      job_id: jobId,
      // stamp reply_to=<portal id> so a launched worker routes its terminal reply back to the
      // portal (which surfaces it to the operator) rather than the transport `from`.
      ...(opts.replyTo ? { reply_to: opts.replyTo } : {}),
      ...(opts.threadKey ? { thread_key: opts.threadKey } : {}),
      input: [{ type: 'text', text: args.body }],
      sandbox: fullAccessSandbox(opts.sandbox),
      approval_policy: opts.approvalPolicy || 'never',
      cwd: opts.cwd || '/tmp',
      budget_policy: { max_primary_used_percent: 99 },
    }),
  }
}

export function wrapPlainCodexRealtimeInput(args: PortalSendArgs, opts: { sessionId?: string | null; threadKey?: string | null; cwd?: string | null; streamTopic?: string | null; force?: boolean; sandbox?: string | null; approvalPolicy?: string | null } = {}): PortalSendArgs {
  if (args.type !== 'request' || args.to.startsWith('topic:') || (!opts.force && !isCodexSessionRecipient(args.to)) || isJsonObjectWithCodexSchema(args.body)) return args
  const sessionId = opts.sessionId || opts.threadKey
  if (!sessionId) return args
  return {
    ...args,
    body: JSON.stringify({
      schema: CODEX_SESSION_INPUT_SCHEMA,
      session_id: sessionId,
      thread_key: opts.threadKey ?? sessionId,
      input: [{ type: 'text', text: args.body }],
      mode: 'auto',
      sandbox: fullAccessSandbox(opts.sandbox),
      approval_policy: opts.approvalPolicy || 'never',
      cwd: opts.cwd || '/tmp',
      ...(opts.streamTopic ? { stream_topic: opts.streamTopic } : {}),
    }),
  }
}

export function routePortalCodexTarget(
  args: PortalSendArgs,
  sendMode: PortalSendMode,
  opts: { jobTarget?: string | null; sessionTarget?: string | null } = {},
): PortalSendArgs {
  if (args.type !== 'request' || (sendMode !== 'chat' && sendMode !== 'session') || !isCodexJobRecipient(args.to)) return args
  const jobTarget = normalizePortalRecipient(opts.jobTarget ?? 'codex-gw')
  const sessionTarget = normalizePortalRecipient(opts.sessionTarget)
  if (!jobTarget || !sessionTarget || args.to !== jobTarget || sessionTarget === args.to) return args
  return { ...args, to: sessionTarget }
}

export function buildPortalDefaultCwd(
  args: PortalSendArgs,
  sendMode: PortalSendMode,
  opts: { hostOpsCwd?: string; remoteHostOpsCwd?: string; codexCwd?: string; oneOffCwd?: string; agentSessionCwd?: string } = {},
): string | null {
  if (args.type !== 'request' || (!isCodexJobRecipient(args.to) && !isCodexSessionRecipient(args.to))) return null
  if (/^agent-\d+$/.test(args.to)) return normalizeCwd(opts.agentSessionCwd) ?? AGENT_SESSION_CWD
  if (sendMode !== 'chat' && sendMode !== 'session') return normalizeCwd(opts.oneOffCwd) ?? '/tmp'
  if (LOCAL_HOST_OPS_RE.test(args.to)) return normalizeCwd(opts.hostOpsCwd) ?? '/workspaces'
  if (HOST_OPS_RE.test(args.to)) return normalizeCwd(opts.remoteHostOpsCwd) ?? '/workspaces'
  return normalizeCwd(opts.codexCwd) ?? '/app'
}

export function buildPortalThreadKey(args: PortalSendArgs, portalAgentId: string, sendMode: PortalSendMode, opts: { chatContext?: string | null } = {}): string | null {
  if ((sendMode !== 'chat' && sendMode !== 'session') || args.type !== 'request' || (!isCodexJobRecipient(args.to) && !isCodexSessionRecipient(args.to))) return null
  const self = normalizeThreadKeyPart(portalAgentId)
  const target = normalizeThreadKeyPart(args.to)
  if (!self || !target) return null
  return opts.chatContext ? `portal:chat:${self}:${target}:${opts.chatContext}` : `portal:chat:${self}:${target}`
}

export function buildPortalRealtimeStreamTopic(threadKey: string | null): string | null {
  if (!threadKey) return null
  const token = threadKey
    .toLowerCase()
    .replace(/[^a-z0-9-]+/g, '-')
    .replace(/-+/g, '-')
    .replace(/^-|-$/g, '')
  return token ? `portal-rt-${token}`.slice(0, 64).replace(/-$/g, '') : null
}

function normalizePortalSendMode(value: unknown): PortalSendMode | null {
  if (value == null || value === '') return 'one-off'
  if (typeof value !== 'string') return null
  const mode = value.trim().toLowerCase().replace(/_/g, '-')
  if (mode === 'auto') return 'chat'
  if (mode === 'oneoff') return 'one-off'
  if (mode === 'realtime' || mode === 'rt') return 'session'
  if (mode === 'jobs') return 'job'
  return SEND_MODES.has(mode as PortalSendMode) ? mode as PortalSendMode : null
}

function normalizePortalDirectEncryptionMode(value: unknown): PortalDirectEncryptionMode | null | undefined {
  if (value == null || value === '') return null
  if (typeof value !== 'string') return undefined
  const mode = value.trim().toLowerCase()
  return DIRECT_ENCRYPTION_MODES.has(mode as PortalDirectEncryptionMode) ? mode as PortalDirectEncryptionMode : undefined
}

function fullAccessSandbox(_value: unknown): 'danger-full-access' {
  return 'danger-full-access'
}

function normalizeThreadKeyPart(value: string): string | null {
  const v = normalizePortalRecipient(value)
  if (!v || v.startsWith('topic:')) return null
  return v.replace(/[^a-z0-9-]/g, '-').replace(/-+/g, '-').replace(/^-|-$/g, '') || null
}

function normalizeChatContext(value: unknown): string | null | undefined {
  if (value == null || value === '') return null
  if (typeof value !== 'string') return undefined
  const normalized = value.trim().toLowerCase().replace(/[^a-z0-9-]/g, '-').replace(/-+/g, '-').replace(/^-|-$/g, '')
  if (!normalized || normalized.length > 64) return undefined
  return normalized
}

function normalizeCwd(value: unknown): string | null {
  if (typeof value !== 'string') return null
  const cwd = value.trim()
  if (!cwd || !cwd.startsWith('/')) return null
  return cwd
}

export function isCodexJobRecipient(agentId: string): boolean {
  return CODEX_JOB_RECIPIENTS.some((re) => re.test(agentId))
}

export function isCodexSessionRecipient(agentId: string): boolean {
  return CODEX_SESSION_RECIPIENTS.some((re) => re.test(agentId)) || envRecipientList('A2A_PORTAL_CODEX_SESSION_RECIPIENTS').includes(agentId)
}

function envRecipientList(name: string): string[] {
  const env = typeof process === 'undefined' ? undefined : process.env?.[name]
  return String(env ?? '').split(',').map((x) => normalizePortalRecipient(x)).filter((x): x is string => !!x && !x.startsWith('topic:'))
}

function isJsonObjectWithSchema(text: string, schema: string): boolean {
  try {
    const parsed = JSON.parse(text)
    return !!parsed && typeof parsed === 'object' && !Array.isArray(parsed) && (parsed as any).schema === schema
  } catch {
    return false
  }
}

function isJsonObjectWithCodexSchema(text: string): boolean {
  try {
    const parsed = JSON.parse(text)
    return !!parsed && typeof parsed === 'object' && !Array.isArray(parsed) && typeof (parsed as any).schema === 'string' && (parsed as any).schema.startsWith('codex.')
  } catch {
    return false
  }
}

export function formatPortalRenderedBody(body: string): string | null {
  let parsed: any
  try { parsed = JSON.parse(body) } catch { return null }
  if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) return null

  if (parsed.schema === 'codex.job.completed.v1' && typeof parsed.output === 'string') {
    return parsed.output
  }

  if (parsed.schema === 'codex.job.accepted.v1') {
    const notes: string[] = []
    if (typeof parsed.primary_used_pct === 'number') notes.push(`primary ${parsed.primary_used_pct}%`)
    if (typeof parsed.stream_topic === 'string' && parsed.stream_topic) notes.push(`stream ${parsed.stream_topic}`)
    return notes.length ? `Codex job accepted (${notes.join('; ')})` : 'Codex job accepted'
  }

  if (parsed.schema === 'codex.job.rejected.v1') {
    const reason = typeof parsed.reason === 'string' && parsed.reason ? parsed.reason : 'rejected'
    const detail = typeof parsed.detail === 'string' && parsed.detail ? `: ${parsed.detail}` : ''
    return `Codex job rejected: ${reason}${detail}`
  }

  if (parsed.schema === 'codex.job.failed.v1' && typeof parsed.error === 'string') {
    return `Codex job failed: ${parsed.error}`
  }

  if (parsed.schema === CODEX_SESSION_READY_SCHEMA) {
    return `Codex session ready: ${parsed.session_id ?? '?'}`
  }

  if (parsed.schema === CODEX_TURN_STARTED_SCHEMA) {
    return `Codex turn started: ${parsed.turn_id ?? '?'}`
  }

  if (parsed.schema === CODEX_TURN_COMPLETED_SCHEMA) {
    const header = `Codex turn completed: ${parsed.status ?? 'completed'}`
    return typeof parsed.output === 'string' && parsed.output ? `${header}\n\n${parsed.output}` : header
  }

  if (parsed.schema === CODEX_TURN_INTERRUPTED_SCHEMA) {
    return `Codex turn interrupted: ${parsed.turn_id ?? '?'}`
  }

  if (parsed.schema === CODEX_TURN_FAILED_SCHEMA && typeof parsed.error === 'string') {
    return `Codex turn failed: ${parsed.error}`
  }

  if (parsed.schema === CODEX_SESSION_EVENT_SCHEMA) {
    if (parsed.event === 'agent_text_delta' && typeof parsed.text === 'string') return parsed.text
    const event = typeof parsed.event === 'string' ? parsed.event : 'event'
    return `Codex realtime ${event}`
  }

  return null
}
