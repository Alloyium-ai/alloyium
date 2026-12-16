import { z } from 'zod'
import { openTunnelAuditKey, type TunnelAuditKey } from './tunnel_audit.ts'
import { isCredentialMaterial } from '../runtime/runtime_config_import_credentials.ts'
import { canonicalJson, type RuntimeConfigResolver } from '../runtime/runtime_config_plane.ts'
import type { RuntimeConfigProjectionVerifier } from '../runtime/runtime_config_projection.ts'
import { isJobSiteTool, isJobSiteWrite, jobSiteArguments, loginValue } from '../access/job_site_policy.ts'
import { jobSiteLocator, jobSiteErrorCode } from '../access/job_site_credentials.ts'
import { randomUUID } from 'node:crypto'
import { CompanionNativeSendError, companionSendArguments, validateCompanionMessage } from './companion_send.ts'
import { throwIfTunnelAborted } from './tunnel_abort.ts'
import { companionInboxArguments, hasFleetScope, peerArgument } from './companion_fleet_policy.ts'
import type { EventMutationControl } from './companion_events_policy.ts'
import {
  argumentDigest, readTunnelPolicy, sha256, TUNNEL_RECEIPT_SCHEMA, TUNNEL_TOOL_NAMES, tunnelKeyPrefix,
  tunnelPeerUri, validateTunnelBinding, type TunnelEnrollment, type TunnelPolicy,
  type TunnelSession, type TunnelToolName, type VerifiedTunnelPolicy,
} from './tunnel_policy.ts'

export interface TunnelRedis {
  get(key: string): Promise<string | null>
  send(command: string, args: string[]): Promise<unknown>
}
export type TunnelResult = { content: Array<{ type: 'text'; text: string }>; isError?: boolean }
export type TunnelWorkObserver = (state: 'started' | 'settled') => Promise<void>
export type TunnelDispatch = (name: TunnelToolName, args: Record<string, unknown>, policy: TunnelPolicy, signal: AbortSignal,
  revalidate?: () => Promise<void>) => Promise<unknown>
export type TunnelAudit = {
  schema: 'alloyium.mcp.tunnel.audit.v2'; peer: string; session: string;
  actor: string | null; tool: string; digest_algorithm: 'hmac-sha256'; audit_key_id: string | null; argument_hmac_sha256: string | null;
  policy_revision: number | null; projection_sha256: string | null;
  outcome: string; operation_id: string | null; result_hmac_sha256?: string;
  downstream_ids?: string[];
}

// Receipts are placed by an independently authenticated operator surface, never
// accepted from tool arguments. Compare the exact receipt again inside Redis to
// close cancellation/replacement races. Durable nonce records have no expiry:
// losing a network reply cannot make the operation executable a second time.
const CONSUME_RECEIPT = `
if redis.call('GET', KEYS[1]) ~= ARGV[1] then return 'cancelled' end
if redis.call('EXISTS', KEYS[2]) ~= 0 then return 'consumed' end
redis.call('XADD', KEYS[3], '*', 'event', ARGV[3])
redis.call('SET', KEYS[2], ARGV[2])
return 'consumed-now'
`
const COMPLETE_OPERATION = `
if redis.call('GET', KEYS[1]) ~= ARGV[1] then return 'changed' end
redis.call('XADD', KEYS[2], '*', 'event', ARGV[3])
redis.call('SET', KEYS[1], ARGV[2])
return 'completed'
`
const RESERVE_JOB_SITE_OPERATION = `
if redis.call('EXISTS', KEYS[1]) ~= 0 then return 'consumed' end
redis.call('XADD', KEYS[2], '*', 'event', ARGV[2])
redis.call('SET', KEYS[1], ARGV[1])
return 'reserved'
`
const receiptSchema = z.strictObject({
  schema: z.literal(TUNNEL_RECEIPT_SCHEMA), key_id: z.string(), signature: z.string(),
  actor: z.string(), peer: z.string(), session: z.string(), tool: z.enum(['a2a_send', 'a2a_job_site_generate_store', 'a2a_job_site_store_received']),
  argument_sha256: z.string(), resources: z.array(z.string()),
  digest_algorithm: z.literal('hmac-sha256').optional(), audit_key_id: z.string().optional(),
  policy_revision: z.number().int().positive(), projection_sha256: z.string(),
  nonce: z.string().uuid(), issued_at: z.number().int(), expires_at: z.number().int(),
  cancelled: z.literal(false),
})

export function tunnelResult(value: unknown, isError = false): TunnelResult {
  return { content: [{ type: 'text', text: JSON.stringify(value) }], ...(isError ? { isError: true } : {}) }
}

function plainObject(value: unknown): value is Record<string, unknown> {
  return !!value && typeof value === 'object' && !Array.isArray(value)
}

/** Decode downstream JSON without exporting arbitrary text, metadata or credentials. */
function unwrapResult(result: unknown): Record<string, unknown> {
  if (!plainObject(result)) throw new Error('tunnel_downstream_contract')
  if (Array.isArray(result.content)) {
    if (result.isError === true || result.content.length !== 1) throw new Error('tunnel_downstream_error')
    const block = result.content[0]
    if (!plainObject(block) || block.type !== 'text' || typeof block.text !== 'string') throw new Error('tunnel_downstream_contract')
    const decoded: unknown = JSON.parse(block.text)
    if (!plainObject(decoded) || decoded.ok !== true) throw new Error('tunnel_downstream_error')
    return decoded
  }
  if (result.ok !== true) throw new Error('tunnel_downstream_error')
  return result
}

/** One session boundary, reused for MCP and direct core calls. Policy is never cached. */
export class TunnelGuard {
  private inflight = 0
  constructor(
    readonly enrollment: TunnelEnrollment,
    readonly session: TunnelSession,
    private readonly resolver: RuntimeConfigResolver | null,
    private readonly redis: TunnelRedis,
    private readonly dispatch: TunnelDispatch,
    private readonly now: () => number = Date.now,
    private readonly approvalVerifier?: RuntimeConfigProjectionVerifier,
    private readonly validatePolicy?: (policy: VerifiedTunnelPolicy) => void,
  ) {}

  async policy(): Promise<VerifiedTunnelPolicy> {
    const current = await readTunnelPolicy(this.resolver, this.session.peerId)
    validateTunnelBinding(this.enrollment, this.session, current.value)
    this.validatePolicy?.(current)
    return current
  }

  async catalog(): Promise<{ tools: unknown[]; resources: unknown[]; fingerprint: string; pollMs: number }> {
    const current = await this.policy()
    const policy = current.value
    const tools = policy.enabled ? policy.tools
      .filter(grant => grant.name !== 'a2a_send' || policy.writes_enabled)
      .filter(grant => !isJobSiteTool(grant.name) || policy.job_sites && policy.job_sites.approval_mode !== 'disabled')
      .map(grant => this.tool(grant.name, policy)) : []
    const resources = policy.enabled ? policy.resources.map(grant => ({
      uri: grant.uri, name: grant.name, mimeType: 'application/json',
    })) : []
    return { tools, resources, fingerprint: argumentDigest({ tools, resources }), pollMs: policy.limits.catalog_poll_ms }
  }

  /** Event methods share the signed identity, capacity, and keyed audit boundary. */
  async eventOperation<T>(method: string, input: unknown, run: (control: EventMutationControl) => Promise<T>, observe?: TunnelWorkObserver,
    signal?: AbortSignal): Promise<T> {
    const current = await this.policy(), policy = current.value
    if ((!policy.enabled || !policy.events) && !['events/unsubscribe', 'events/list'].includes(method)) throw new Error('tunnel_events_denied')
    if (Buffer.byteLength(canonicalJson(input)) > policy.limits.max_arguments_bytes) throw new Error('tunnel_arguments_invalid')
    if (this.inflight >= policy.limits.max_inflight) throw new Error('tunnel_capacity_unavailable')
    this.inflight++
    let audit: TunnelAudit | undefined
    let committed = false
    try {
      const key = await openTunnelAuditKey(policy.audit)
      audit = { schema: 'alloyium.mcp.tunnel.audit.v2', peer: this.session.peerId,
        session: this.session.sessionId, actor: this.session.peerId, tool: method, digest_algorithm: 'hmac-sha256',
        audit_key_id: key.keyId, argument_hmac_sha256: key.digest('argument', input), policy_revision: current.revision,
        projection_sha256: current.sha256, outcome: 'admitted', operation_id: null }
      throwIfTunnelAborted(signal)
      if (!await this.audit(policy, audit)) throw new Error('tunnel_audit_unavailable')
      await observe?.('started')
      const result = await run({ signal, onCommit: () => { committed = true } })
      if (!committed) throwIfTunnelAborted(signal)
      audit.outcome = committed && signal?.aborted ? 'committed_client_cancelled' : 'success'
      audit.result_hmac_sha256 = key.digest('result', result)
      if (!await this.audit(policy, audit)) throw new Error('tunnel_audit_unavailable')
      return result
    } catch (error) {
      if (audit) {
        audit.outcome = committed ? signal?.aborted ? 'committed_client_cancelled' : 'committed_response_failed'
          : signal?.aborted ? 'tunnel_call_cancelled'
            : error instanceof Error && /^tunnel_[a-z_]+$/.test(error.message) ? error.message : 'tunnel_event_failed'
        await this.audit(policy, audit)
      }
      throw error
    } finally { this.inflight--; await observe?.('settled').catch(() => {}) }
  }

  private tool(name: TunnelToolName, policy: TunnelPolicy): unknown {
    const schema = z.toJSONSchema(this.argumentSchema(name, policy))
    // These annotations describe implementation semantics, never configurable permissions.
    const readOnly = name !== 'a2a_send' && name !== 'a2a-inbox-messages' && !isJobSiteWrite(name)
    return {
      name, description: isJobSiteTool(name)
        ? name === 'a2a_job_site_retrieve' ? 'Retrieve selected login fields for your own job-site account.'
          : name === 'a2a_job_site_generate_store' ? 'Generate and store a password for your own job-site account. Creation never replaces an existing account.'
            : 'Store received login fields for your own job-site account. An update requires the current opaque version.'
        : name === 'a2a-inbox-messages' ? 'List, read, acknowledge, or wait for your durable inbox. Reads retain messages. Reply with a2a_send and corr equal to the request id.'
        : readOnly ? 'Read granted A2A resources on the dev fleet.' : policy.send?.delegation
          ? 'Send as your Companion peer. msg gives context; request asks for an answer or action; reply uses corr. A receipt proves durable publication. Read the inbox for admission, status, and replies.'
          : 'Send one independently approved message to an exact recipient.',
      inputSchema: schema,
      annotations: { readOnlyHint: readOnly, destructiveHint: !readOnly, idempotentHint: readOnly, openWorldHint: !readOnly },
    }
  }

  private argumentSchema(name: TunnelToolName, policy: TunnelPolicy): z.ZodType {
    if (isJobSiteTool(name)) return jobSiteArguments(name)
    const peer = peerArgument(policy)
    const id = z.number().int().positive().max(Number.MAX_SAFE_INTEGER)
    const limit = id.max(policy.limits.max_list_items)
    switch (name) {
      case 'a2a_peers': return hasFleetScope(policy) ? z.strictObject({ cursor: z.string().optional(), limit: limit.optional() }) : z.strictObject({})
      case 'a2a-inbox-messages': return companionInboxArguments(policy)
      case 'a2a_peer_detail':
      case 'a2a_peer_capabilities': return z.strictObject({ agent_id: peer })
      case 'a2a_taskboard_get_task': return z.strictObject({ task_id: id })
      case 'a2a_taskboard_get_task_dependencies': return z.strictObject({ task_id: id, limit })
      case 'a2a_taskboard_recent_epics': return z.strictObject({ project_id: id, limit })
      case 'a2a_taskboard_epic_tasks': return z.strictObject({ project_id: id, epic_id: id, limit })
      case 'a2a_send': return policy.send?.delegation ? companionSendArguments(policy)
        : z.strictObject({ to: z.string(), type: z.enum(['msg', 'request']), body: z.string() })
    }
  }

  private authorize(name: TunnelToolName, args: Record<string, unknown>, policy: TunnelPolicy, resource?: string): string[] {
    if (!policy.enabled) throw new Error('tunnel_disabled')
    if (resource !== undefined) {
      if (name !== 'a2a_peer_detail') throw new Error('tunnel_resource_denied')
      const grant = policy.resources.find(grant => grant.uri === resource)
      if (!grant || grant.peer_id !== args.agent_id) throw new Error('tunnel_resource_denied')
    } else if (!policy.tools.some(grant => grant.name === name)) throw new Error('tunnel_tool_denied')
    const parsed = this.argumentSchema(name, policy).safeParse(args)
    if (!parsed.success || Buffer.byteLength(canonicalJson(args)) > policy.limits.max_arguments_bytes) throw new Error('tunnel_arguments_invalid')
    if (isJobSiteTool(name)) {
      if (!policy.job_sites || policy.job_sites.approval_mode === 'disabled' || !policy.review_evidence
        || policy.job_sites.owner_peer_id !== this.session.peerId || policy.namespace !== 'companion') throw new Error('tunnel_resource_denied')
      return [] // A stable keyed locator replaces all private site/account data below.
    }
    if (name === 'a2a-inbox-messages') return [`a2a://inbox/${this.session.peerId}`]
    if (name === 'a2a_send') {
      if (!policy.writes_enabled || !policy.review_evidence || !policy.send) throw new Error('tunnel_writes_disabled')
      if (policy.send.delegation) {
        validateCompanionMessage(args, policy)
        return [`a2a://peer/${args.to}`]
      }
      if (!policy.send.recipients.includes(String(args.to)) || !policy.send.message_types.includes(args.type as 'msg' | 'request')
        || Buffer.byteLength(String(args.body)) > policy.send.body_max_bytes) throw new Error('tunnel_resource_denied')
      let body: unknown
      try { body = JSON.parse(String(args.body)) } catch { throw new Error('tunnel_arguments_invalid') }
      // Only a schema-tagged JSON message is supported; unbounded arbitrary text,
      // topic broadcasts and reply/credential envelopes are not dispatchable.
      if (!plainObject(body) || body.schema !== policy.send.body_schema) throw new Error('tunnel_arguments_invalid')
      const shape: Record<string, z.ZodType> = { schema: z.literal(policy.send.body_schema) }
      for (const [field, rule] of Object.entries(policy.send.body_fields)) {
        let validator: z.ZodType = rule.type === 'boolean' ? z.boolean() : rule.type === 'integer'
          ? z.number().int().min(Number.MIN_SAFE_INTEGER).max(Number.MAX_SAFE_INTEGER)
          : rule.values ? z.enum(rule.values as [string, ...string[]]).pipe(z.string().max(rule.max_chars!)) : z.string().max(rule.max_chars!)
        if (!rule.required) validator = validator.optional()
        shape[field] = validator
      }
      if (!z.strictObject(shape).safeParse(body).success) throw new Error('tunnel_arguments_invalid')
      return [`a2a://peer/${args.to}`]
    }
    const taskboard = policy.taskboard
    if (name.startsWith('a2a_taskboard_')) {
      if (!taskboard || ('task_id' in args && !taskboard.task_ids.includes(Number(args.task_id)))
        || ('epic_id' in args && !taskboard.epic_ids.includes(Number(args.epic_id)))
        || ('project_id' in args && !taskboard.project_ids.includes(Number(args.project_id)))) throw new Error('tunnel_resource_denied')
      return [canonicalJson(args)]
    }
    return name === 'a2a_peers' ? policy.peer_ids.map(tunnelPeerUri) : [tunnelPeerUri(String(args.agent_id))]
  }

  async call(name: string, input: unknown, resource?: string, observeWork?: TunnelWorkObserver, signal?: AbortSignal): Promise<TunnelResult> {
    let digest: string
    let frozen: unknown
    try { frozen = JSON.parse(canonicalJson(input)); digest = isJobSiteTool(name) ? '' : argumentDigest(frozen) } catch { digest = sha256('unserializable') }
    let current: VerifiedTunnelPolicy | undefined
    const audit: TunnelAudit = {
      schema: 'alloyium.mcp.tunnel.audit.v2', peer: this.session.peerId, session: this.session.sessionId,
      actor: null, tool: TUNNEL_TOOL_NAMES.includes(name as TunnelToolName) ? name : 'excluded',
      digest_algorithm: 'hmac-sha256', audit_key_id: null, argument_hmac_sha256: null, policy_revision: null, projection_sha256: null,
      outcome: 'denied', operation_id: null,
    }
    let admitted = false
    let auditKey: TunnelAuditKey | undefined
    let operation: { key: string; pending: string; expiresAt: number } | undefined
    try {
      throwIfTunnelAborted(signal)
      current = await this.policy()
      throwIfTunnelAborted(signal)
      audit.policy_revision = current.revision
      audit.projection_sha256 = current.sha256
      const policy = current.value
      auditKey = await openTunnelAuditKey(policy.audit)
      throwIfTunnelAborted(signal)
      audit.audit_key_id = auditKey.keyId
      audit.argument_hmac_sha256 = auditKey.digest('argument', frozen ?? { unavailable: true })
      if (isJobSiteTool(name)) digest = audit.argument_hmac_sha256
      if (!plainObject(frozen)) throw new Error('tunnel_arguments_invalid')
      // Copy once so callers cannot alter an authorized object while async checks run.
      const args: Record<string, unknown> = resource !== undefined
        ? { agent_id: policy.resources.find(grant => grant.uri === resource)?.peer_id ?? '' }
        : frozen
      const resources = this.authorize(name as TunnelToolName, args, policy, resource)
      if (isJobSiteTool(name)) resources.push(`companion://job-sites/${await jobSiteLocator(policy.job_sites!, args)}`)
      throwIfTunnelAborted(signal)
      if (this.inflight >= policy.limits.max_inflight) throw new Error('tunnel_capacity_unavailable')
      this.inflight++
      admitted = true
      audit.outcome = 'admitted'
      if (name === 'a2a_send') {
        operation = policy.send?.delegation ? await this.reserveDelegatedSend(current, args, audit)
          : await this.consumeApproval(current, args, resources, audit, name, auditKey)
      } else if (isJobSiteWrite(name)) {
        const locator = resources[0]!.slice('companion://job-sites/'.length)
        const operationKey = `${tunnelKeyPrefix(policy.deployment_id)}job-site-operation:${locator}:${args.expected_version ?? 'create'}`
        operation = policy.job_sites!.approval_mode === 'receipt'
          ? await this.consumeApproval(current, args, resources, audit, name as TunnelToolName, auditKey, operationKey)
          : await this.reserveJobSiteOperation(current, audit, operationKey)
      } else if (!await this.audit(policy, audit) && (isJobSiteTool(name) || policy.audit.read_failure === 'deny')) throw new Error('tunnel_audit_unavailable')

      // Auditing and approval validation can await I/O. Re-read policy as the final
      // step before downstream dispatch; any revision change requires a new approval.
      const commit = await this.policy()
      throwIfTunnelAborted(signal)
      this.authorize(name as TunnelToolName, args, commit.value, resource)
      if (commit.revision !== current.revision || commit.sha256 !== current.sha256) throw new Error('tunnel_policy_changed')
      if (operation && this.now() >= operation.expiresAt) throw new Error('tunnel_approval_expired')
      const dispatch = await this.dispatchWithDeadline(name as TunnelToolName, args, policy, observeWork, async () => {
        const live = await this.policy()
        throwIfTunnelAborted(signal)
        this.authorize(name as TunnelToolName, args, live.value, resource)
        if (live.revision !== current!.revision || live.sha256 !== current!.sha256) throw new Error('tunnel_policy_changed')
        if (operation && this.now() >= operation.expiresAt) throw new Error('tunnel_approval_expired')
      }, signal)
      // A timeout retains capacity and sends settlement only after downstream work ends.
      if (dispatch.expired) admitted = false
      if ('error' in dispatch) throw dispatch.error
      const raw = dispatch.value
      if (name === 'a2a_send' && operation) {
        // Keep a verified publication ID in the audit when cancellation races with its acknowledgement.
        try { audit.downstream_ids = [String(this.exportResult(name, args, raw, policy).id)] } catch {}
      }
      const fresh = await this.policy()
      throwIfTunnelAborted(signal)
      this.authorize(name as TunnelToolName, args, fresh.value, resource)
      if (fresh.revision !== current.revision || fresh.sha256 !== current.sha256) throw new Error('tunnel_policy_changed')
      const result = this.exportResult(name as TunnelToolName, args, raw, fresh.value)
      const encoded = canonicalJson(result)
      if (Buffer.byteLength(encoded) > fresh.value.limits.max_result_bytes) throw new Error('tunnel_result_too_large')
      audit.outcome = 'success'
      audit.result_hmac_sha256 = auditKey.digest('result', result)
      audit.downstream_ids = name === 'a2a_send' && typeof result.id === 'string' ? [result.id] : []
      if (operation) {
        const terminal = canonicalJson({ state: 'completed', [isJobSiteTool(name) || policy.send?.delegation && name === 'a2a_send' ? 'argument_hmac_sha256' : 'argument_sha256']:
          policy.send?.delegation && name === 'a2a_send' ? audit.argument_hmac_sha256 : digest,
          outcome: 'success', downstream_ids: audit.downstream_ids })
        const outcome = await this.redis.send('EVAL', [COMPLETE_OPERATION, '2', operation.key, policy.audit.stream, operation.pending, terminal, canonicalJson(audit)])
        if (outcome !== 'completed') throw new Error('tunnel_operation_ambiguous')
      } else if (!await this.audit(fresh.value, audit) && (isJobSiteTool(name) || fresh.value.audit.read_failure === 'deny')) throw new Error('tunnel_audit_unavailable')
      return tunnelResult(result)
    } catch (error) {
      const code = error instanceof CompanionNativeSendError ? error.message
        : error instanceof Error && /^tunnel_[a-z_]+$/.test(error.message)
        ? error.message.startsWith('tunnel_job_site_') ? jobSiteErrorCode(error) : error.message : 'tunnel_downstream_error'
      audit.outcome = operation ? 'ambiguous' : code
      if (current) await this.audit(current.value, audit)
      else this.localAudit(audit)
      // A pending operation is deliberately retained when a write may have reached
      // downstream. Cancellation/reconnect must inspect it, never retry the send.
      return tunnelResult({ ok: false, error: code, ...(operation ? { operation_state: 'pending', operation_id: audit.operation_id } : {}) }, true)
    } finally {
      if (admitted) this.inflight--
    }
  }

  private async dispatchWithDeadline(name: TunnelToolName, args: Record<string, unknown>, policy: TunnelPolicy,
    observeWork?: TunnelWorkObserver, revalidate?: () => Promise<void>, signal?: AbortSignal): Promise<{ expired: boolean; value?: unknown; error?: unknown }> {
    if (observeWork) await observeWork('started')
    const controller = new AbortController()
    const cancel = () => controller.abort(new Error('tunnel_call_cancelled'))
    signal?.addEventListener('abort', cancel, { once: true })
    if (signal?.aborted) cancel()
    const work = Promise.resolve().then(() => {
      throwIfTunnelAborted(controller.signal)
      return this.dispatch(name, args, policy, controller.signal, revalidate)
    })
    let deadline: ReturnType<typeof setTimeout> | undefined
    let expired = false
    const settled = async (): Promise<void> => { await observeWork?.('settled').catch(() => {}) }
    try {
      const value = await Promise.race([work, new Promise<never>((_, reject) => {
        deadline = setTimeout(() => { expired = true; controller.abort(new Error('tunnel_call_timeout')); reject(new Error('tunnel_call_timeout')) }, policy.limits.call_timeout_ms)
      })])
      await settled()
      return { expired, value }
    } catch (error) {
      if (expired) void work.then(settled, settled).finally(() => { this.inflight-- })
      else await settled()
      return { expired, error }
    } finally { if (deadline) clearTimeout(deadline); signal?.removeEventListener('abort', cancel) }
  }

  async readResource(uri: string, observeWork?: TunnelWorkObserver, signal?: AbortSignal): Promise<{ contents: Array<{ uri: string; mimeType: string; text: string }> }> {
    const result = await this.call('a2a_peer_detail', { uri }, uri, observeWork, signal)
    if (result.isError) throw new Error('tunnel_resource_denied')
    return { contents: [{ uri, mimeType: 'application/json', text: result.content[0]!.text }] }
  }

  private exportResult(name: TunnelToolName, args: Record<string, unknown>, raw: unknown, policy: TunnelPolicy): Record<string, unknown> {
    const result = unwrapResult(raw)
    if (isJobSiteTool(name)) {
      const fields = name === 'a2a_job_site_retrieve' ? args.fields as string[] : []
      const shape: Record<string, z.ZodType> = { ok: z.literal(true), id: z.string().regex(/^[a-f0-9]{64}$/),
        version: z.string().regex(/^(?:[a-f0-9]{2}:){31}[a-f0-9]{2}$/) }
      for (const field of fields) shape[field] = loginValue
      const parsed = z.strictObject(shape).safeParse(result)
      if (!parsed.success) throw new Error('tunnel_downstream_contract')
      return parsed.data as Record<string, unknown>
    }
    if (name === 'a2a_send') {
      if (typeof result.id !== 'string' || !/^[A-Za-z0-9_-]+$/.test(result.id)) throw new Error('tunnel_downstream_contract')
      if (policy.send?.delegation) {
        if (result.mode !== 'jetstream' || !Number.isSafeInteger(result.seq) || result.seq <= 0) throw new Error('tunnel_downstream_contract')
        return { ok: true, id: result.id, operation_id: args.operation_id, sender: this.session.peerId, to: args.to,
          type: args.type, publication: 'durable', sequence: result.seq, admission: 'unobserved', reply: 'unobserved' }
      }
      return { ok: true, id: result.id }
    }
    if (name.startsWith('a2a_taskboard_')) return result // dedicated reader validates ancestry and exports fields
    if (name === 'a2a-inbox-messages') {
      if (result.self !== this.session.peerId) throw new Error('tunnel_downstream_contract')
      const messages = Array.isArray(result.messages) ? result.messages : result.message ? [result.message] : []
      if (messages.some(message => !plainObject(message) || message.to !== this.session.peerId
        || typeof message.id !== 'string' || typeof message.body !== 'string')) throw new Error('tunnel_downstream_contract')
      return result
    }
    if (hasFleetScope(policy)) {
      if (name !== 'a2a_peers') return result
      if (!Array.isArray(result.peers)) throw new Error('tunnel_downstream_contract')
      const peers = result.peers.filter(row => plainObject(row) && typeof row.id === 'string')
        .sort((left, right) => String(left.id).localeCompare(String(right.id)))
        .filter(row => !args.cursor || String(row.id) > String(args.cursor))
      const limit = Number(args.limit ?? policy.limits.max_list_items), page = peers.slice(0, limit)
      return { ...result, peers: page, count: page.length, next_cursor: peers.length > page.length ? page.at(-1)?.id : null }
    }
    const rows = name === 'a2a_peer_capabilities' ? [{ ...result, id: result.agent_id }] : result.peers
    if (!Array.isArray(rows)) throw new Error('tunnel_downstream_contract')
    const peers = rows.filter(row => plainObject(row) && policy.peer_ids.includes(String(row.id)))
      .filter(row => name === 'a2a_peers' || row.id === args.agent_id)
      .slice(0, policy.limits.max_list_items).map(row => this.exportPeer(row, policy))
    return { ok: true, peers, count: peers.length }
  }

  private exportPeer(row: Record<string, unknown>, policy: TunnelPolicy): Record<string, unknown> {
    const out: Record<string, unknown> = {}
    for (const field of policy.peer_export_fields) {
      const value = row[field]
      if (field === 'encryption') { if (typeof value === 'boolean') out[field] = value }
      else if (field === 'features') {
        if (Array.isArray(value) && value.every(token => typeof token === 'string' && /^[a-z0-9._-]+$/.test(token) && !isCredentialMaterial(token))) out[field] = value.slice(0, policy.limits.max_list_items)
      } else if (typeof value === 'string' && /^[a-zA-Z0-9._-]+$/.test(value) && !isCredentialMaterial(value)) out[field] = value.slice(0, policy.limits.max_text_chars)
    }
    return out
  }

  private async consumeApproval(current: VerifiedTunnelPolicy, args: Record<string, unknown>, resources: string[], audit: TunnelAudit,
    name: TunnelToolName, auditKey: TunnelAuditKey, operationKeyOverride?: string): Promise<{ key: string; pending: string; expiresAt: number }> {
    const prefix = tunnelKeyPrefix(current.value.deployment_id)
    const identity = { peer: this.session.peerId, session: this.session.sessionId, tool: name, arguments: args }
    const locator = isJobSiteTool(name) ? auditKey.digest('argument', identity) : argumentDigest(identity)
    const receiptKey = `${prefix}approval:${locator}`
    const raw = await this.redis.get(receiptKey)
    let receipt: z.infer<typeof receiptSchema>
    try { receipt = receiptSchema.parse(JSON.parse(raw ?? 'null')) } catch { throw new Error('tunnel_approval_unavailable') }
    const { signature, ...claims } = receipt
    if (!this.approvalVerifier || !current.value.confirmation.key_ids.includes(receipt.key_id)
      || !current.value.confirmation.actors.includes(receipt.actor)) throw new Error('tunnel_approval_untrusted')
    if (!await this.approvalVerifier.verify(receipt.key_id, canonicalJson(claims), signature)) throw new Error('tunnel_approval_untrusted')
    const now = this.now()
    if (receipt.issued_at > now || receipt.expires_at <= now || receipt.expires_at <= receipt.issued_at
      || receipt.expires_at - receipt.issued_at > current.value.confirmation.max_age_ms) throw new Error('tunnel_approval_expired')
    if (receipt.tool !== name || isJobSiteTool(name) && (receipt.digest_algorithm !== 'hmac-sha256' || receipt.audit_key_id !== auditKey.keyId)
      || receipt.peer !== this.session.peerId || receipt.session !== this.session.sessionId
      || receipt.argument_sha256 !== (isJobSiteTool(name) ? audit.argument_hmac_sha256 : argumentDigest(args))
      || receipt.policy_revision !== current.revision || receipt.projection_sha256 !== current.sha256
      || canonicalJson(receipt.resources) !== canonicalJson(resources)) throw new Error('tunnel_approval_mismatch')
    audit.actor = receipt.actor
    audit.operation_id = receipt.nonce
    const operationKey = operationKeyOverride ?? `${prefix}operation:${receipt.nonce}`
    const pending = canonicalJson({ state: 'pending', peer: this.session.peerId,
      [isJobSiteTool(name) ? 'argument_hmac_sha256' : 'argument_sha256']: isJobSiteTool(name) ? audit.argument_hmac_sha256 : argumentDigest(args), policy_revision: current.revision })
    const consumed = await this.redis.send('EVAL', [CONSUME_RECEIPT, '3', receiptKey, operationKey, current.value.audit.stream, raw!, pending, canonicalJson(audit)])
    if (consumed === 'cancelled') throw new Error('tunnel_approval_cancelled')
    if (consumed !== 'consumed-now') throw new Error('tunnel_approval_consumed')
    return { key: operationKey, pending, expiresAt: receipt.expires_at }
  }

  private async reserveJobSiteOperation(current: VerifiedTunnelPolicy, audit: TunnelAudit,
    key: string): Promise<{ key: string; pending: string; expiresAt: number }> {
    audit.actor = current.value.job_sites!.delegation_actor
    audit.operation_id = randomUUID()
    const pending = canonicalJson({ state: 'pending', peer: this.session.peerId, operation_id: audit.operation_id,
      argument_hmac_sha256: audit.argument_hmac_sha256, policy_revision: current.revision })
    const outcome = await this.redis.send('EVAL', [RESERVE_JOB_SITE_OPERATION, '2', key, current.value.audit.stream, pending, canonicalJson(audit)])
    if (outcome !== 'reserved') throw new Error('tunnel_approval_consumed')
    return { key, pending, expiresAt: Number.POSITIVE_INFINITY }
  }

  private async reserveDelegatedSend(current: VerifiedTunnelPolicy, args: Record<string, unknown>, audit: TunnelAudit)
    : Promise<{ key: string; pending: string; expiresAt: number }> {
    audit.actor = current.value.send!.delegation!.delegation_actor
    audit.operation_id = String(args.operation_id)
    // One caller-selected operation ID stays fenced across reconnects and policy revisions.
    const key = `${tunnelKeyPrefix(current.value.deployment_id)}send-operation:${this.session.peerId}:${audit.operation_id}`
    const pending = canonicalJson({ state: 'pending', peer: this.session.peerId, operation_id: audit.operation_id,
      argument_hmac_sha256: audit.argument_hmac_sha256, policy_revision: current.revision, projection_sha256: current.sha256 })
    const outcome = await this.redis.send('EVAL', [RESERVE_JOB_SITE_OPERATION, '2', key, current.value.audit.stream, pending, canonicalJson(audit)])
    if (outcome !== 'reserved') throw new Error('tunnel_send_operation_consumed')
    return { key, pending, expiresAt: Number.POSITIVE_INFINITY }
  }

  private async audit(policy: TunnelPolicy, event: TunnelAudit): Promise<boolean> {
    try {
      await this.redis.send('XADD', [policy.audit.stream, '*', 'event', canonicalJson(event)])
      return true
    } catch { this.localAudit({ ...event, outcome: 'audit_unavailable' }); return false }
  }

  private localAudit(event: TunnelAudit): void {
    // This fixed-shape fallback contains no arguments, receipts, seed paths or downstream errors.
    console.error(JSON.stringify(event))
  }
}
