import { bindPortalTargetCwdRef } from '../src/portal/a2a_portal_send.ts'
import { callbackWindow, operatorPolicy, VoiceError, type PolicyReader } from './policy.ts'
import { VoiceStore,CALLBACK_BUDGET_WINDOW_MS, type FleetRequest, type RequestState } from './store.ts'

export interface FleetPort { callTool(name: string, args: Record<string, unknown>): Promise<any> }
export function toolDocument(value: any): any {
  if (value?.isError) throw new VoiceError('voice_fleet_tool_failed')
  const body = JSON.parse(value.content[0].text)
  if (!body?.ok) throw new VoiceError('voice_fleet_unavailable')
  return body
}

const receiptStates: Record<string, RequestState> = {
  'codex.job.accepted.v1': 'admitted', 'codex.session.ready.v1': 'admitted',
  'codex.turn.started.v1': 'running', 'codex.job.completed.v1': 'completed',
  'codex.turn.steered.v1':'running','codex.turn.recovery.v1':'running',
  'codex.turn.completed.v1': 'completed', 'codex.job.failed.v1': 'failed',
  'codex.job.rejected.v1': 'failed', 'codex.session.rejected.v1': 'failed',
  'codex.turn.failed.v1': 'failed', 'codex.turn.interrupted.v1': 'failed',
}
const rank: Record<RequestState, number> = { prepared: 0, uncertain: 0, published: 1, admitted: 2, running: 3, completed: 4, failed: 4 }

/** This adapter uses the dedicated signed channel, never the portal identity. */
export class VoiceFleet {
  private publishing: Promise<unknown> = Promise.resolve()
  envelopeId: string | null = null
  constructor(readonly store: VoiceStore, readonly read: PolicyReader, readonly port: FleetPort, readonly checkWork: (operator: string, work: number) => Promise<void>, readonly now = Date.now) {}

  private serialized<T>(work: () => Promise<T>): Promise<T> {
    const next = this.publishing.then(work)
    this.publishing = next.catch(() => {})
    return next
  }

  async request(operator: string, peerId: string, work: number, text: string, authorize: () => void): Promise<FleetRequest> {
    const policy = await this.read()
    const operatorConfig = operatorPolicy(policy, operator)
    const peer = policy.peers.find(row => row.id === peerId)
    if (!peer || !operatorConfig.allowedPeers.includes(peerId) || !Number.isSafeInteger(work) || work <= 0) throw new VoiceError('voice_peer_scope_denied')
    if (!text.trim() || Buffer.byteLength(text) > policy.limits.maxTextBytes) throw new VoiceError('voice_request_too_large')
    await this.checkWork(operator, work)
    const caps = toolDocument(await this.port.callTool('a2a_peer_capabilities', { agent_id: peerId }))
    if (caps.agent_id !== peerId || peer.features.some(f => !caps.features?.includes(f))) throw new VoiceError('voice_peer_capability_missing')
    const row = this.store.prepare(operator, peerId, work,this.now(),policy.limits.maxPendingRequests)
    const body = peer.mode === 'codex-session'
      ? { schema: 'codex.session.input.v1', session_id: row.session, thread_key: row.session, input: [{ type: 'text', text }], mode: 'auto', sandbox: peer.sandbox, approval_policy: peer.approvalPolicy }
      : { schema: 'alloyium.voice.work-request.v1', request_id: row.id, session_id: row.session, work_item_id: work, text }
    const bound = bindPortalTargetCwdRef({ body: JSON.stringify(body) }, caps)
    if (!bound.ok) { this.store.requestState(row.id, 'failed',null,this.now()); throw new VoiceError('voice_peer_admission_unavailable') }
    return this.serialized(async () => {
      try {
        // Re-read authority after capability I/O. An interrupted turn cannot send a stale request.
        const current = await this.read()
        if (!operatorPolicy(current, operator).allowedPeers.includes(peerId)) throw new VoiceError('voice_peer_scope_denied')
        authorize()
        this.envelopeId = row.id
        const result = toolDocument(await this.port.callTool('a2a_send', { to: peerId, type: 'request', body: bound.args.body, thread: row.session, direct_encryption: 'required', requires_features: peer.features }))
        if (result.id !== row.id) throw new VoiceError('voice_publication_identity_mismatch')
        this.store.db.query("UPDATE requests SET state='published',updated_at=?,evidence_at=? WHERE id=? AND state IN ('prepared','uncertain')").run(this.now(),this.now(),row.id)
        return this.store.request(row.id)!
      } catch (error) {
        const observed=this.store.request(row.id)!
        if(rank[observed.state]>=2)return observed
        this.store.requestState(row.id, 'uncertain',null,this.now()); throw error
      }
      finally { this.envelopeId = null }
    })
  }

  async receive(body: string, attrs: Record<string, string>): Promise<void> {
    const policy = await this.read()
    if (attrs.feed !== 'a2a' || attrs.kind !== 'direct' || attrs.to !== policy.agentId || !policy.peers.some(p => p.id === attrs.from)) return this.rejected('sender_denied')
    if (Buffer.byteLength(body) > policy.limits.peerMessageMaxBytes) return this.rejected('body_too_large')
    let document: any
    try { document = JSON.parse(body) } catch { return this.rejected('json_invalid') }
    if(!document||typeof document!=='object'||Array.isArray(document))return this.rejected('document_invalid')
    const eventAt=Date.parse(attrs.ts)
    if(!Number.isFinite(eventAt)||eventAt>this.now()+policy.limits.eventClockSkewMs)return this.rejected('event_time_invalid')
    if (attrs.type === 'reply' && attrs.corr) {
      const row = this.store.request(attrs.corr)
      const state = receiptStates[document.schema]
      if (!row || !state || row.peer !== attrs.from || !attrs.id) return this.rejected('correlation_or_schema_invalid')
      const unboundRejection=document.schema==='codex.session.rejected.v1'&&document.session_id==null
      if(!unboundRejection&&document.session_id!==row.session)return this.rejected('session_mismatch',row.id)
      const turn=document.turn_id
      if(turn!=null&&(typeof turn!=='string'||!turn||turn.length>128))return this.rejected('turn_invalid',row.id)
      if(['codex.turn.started.v1','codex.turn.steered.v1','codex.turn.recovery.v1','codex.turn.completed.v1'].includes(document.schema)&&!turn)return this.rejected('turn_missing',row.id)
      if (!policy.operators.find(operator=>operator.id===row.operator)?.allowedPeers.includes(row.peer)) return this.rejected('peer_scope_denied',row.id)
      const output = typeof document.output === 'string' ? document.output : null
      this.store.db.transaction(()=>{
        const latest=this.store.request(row.id)!
        if (!this.store.receipt(attrs.id, row.id, document.schema,this.now())){this.store.auditRepeated('receipt_duplicate',row.id,this.now());return}
        if(rank[state] < rank[latest.state] || rank[latest.state] === 4){this.rejected('state_regression',row.id);return}
        if(['admitted','running'].includes(state)&&rank[latest.state]>=2&&eventAt<latest.evidence_at){this.rejected('older_progress',row.id);return}
        if(turn&&!this.store.bindTurn(row,turn,attrs.id,this.now())){this.store.audit('receipt_turn_conflict',row.id,this.now());return}
        const linked=this.store.request(row.id)!
        const stale=['admitted','running'].includes(state)&&eventAt+policy.limits.requestStaleMs<=this.now()
        if(!['completed','failed'].includes(linked.state)){
          if(stale){this.store.db.query("UPDATE requests SET state='uncertain',evidence_at=? WHERE id=?").run(eventAt,row.id);this.rejected('stale_progress',row.id)}
          else this.store.requestState(row.id,state,output?.slice(0,policy.limits.maxTextBytes)??null,this.now(),Math.min(eventAt,this.now()))
        }
        if(turn&&(state==='completed'||state==='failed'))this.store.settleTurn(row,turn,state,output?.slice(0,policy.limits.maxTextBytes)??null,attrs.id,this.now())
        this.store.audit('fleet_' + this.store.request(row.id)!.state, row.id, this.now())
      })()
      return
    }
    if (attrs.type !== 'request' || document.schema !== 'alloyium.voice.input-required.v1' || !attrs.id) return this.rejected('message_unsupported')
    if (typeof document.operator_id !== 'string' || typeof document.question !== 'string' || !document.question.trim() || !Number.isSafeInteger(document.work_item_id)) return this.rejected('question_invalid')
    if(!Number.isFinite(eventAt)||eventAt<this.store.callbackFloor()||eventAt>this.now()+policy.limits.eventClockSkewMs||eventAt+policy.callbacks.expiresMs<=this.now())return this.rejected('callback_time_invalid')
    const operator = policy.operators.find(operator=>operator.id===document.operator_id)
    if(!operator)return this.rejected('operator_denied')
    if (!operator.allowedPeers.includes(attrs.from) || !operator.allowedProjects.includes(document.project_id) || document.work_item_id<=0) return this.rejected('question_scope_denied')
    await this.checkWork(operator.id,document.work_item_id)
    this.store.callback(operator.id, attrs.from, attrs.id, document.work_item_id, document.question.slice(0, policy.limits.maxTextBytes), this.now(), policy,eventAt)
  }
  private rejected(reason:string,request?:string):void{this.store.auditRepeated('receipt_rejected',reason+(request?':'+request:''),this.now())}

  async publishDecisions(): Promise<void> {
    const pending=[
      ...(this.store.db.query("SELECT * FROM callback_receipts WHERE state='pending'").all() as any[]).map(row=>({...row,table:'callback_receipts' as const})),
      ...(this.store.db.query("SELECT * FROM decisions WHERE state='pending'").all() as any[]).map(row=>({...row,table:'decisions' as const})),
    ]
    for (const row of pending) {
      await this.serialized(async () => {
        const policy = await this.read()
        const callback = this.store.getCallback(row.callback)!
        if(callback.expires<=this.now()) { this.store.db.query(`UPDATE ${row.table} SET state='expired' WHERE id=?`).run(row.id); return }
        if (!operatorPolicy(policy, callback.operator).allowedPeers.includes(row.peer)) return
        await this.checkWork(callback.operator,callback.work)
        this.store.db.query(`UPDATE ${row.table} SET state='sending' WHERE id=? AND state='pending'`).run(row.id)
        this.envelopeId = row.id
        try {
          const payload=row.table==='decisions'
            ? {schema:'alloyium.voice.decision.v1',decision_id:row.id,work_item_id:callback.work,text:row.body}
            : {schema:'alloyium.voice.input-queued.v1',callback_id:callback.id,request_id:row.corr,work_item_id:callback.work,state:'queued',callback_enabled:policy.callbacks.enabled,contact_enrolled:!!operatorPolicy(policy,callback.operator).callbackContact}
          const envelope=row.table==='decisions'?{type:'reply',corr:row.corr}:{type:'msg'}
          const result = toolDocument(await this.port.callTool('a2a_send', { to: row.peer,...envelope,direct_encryption: 'required', body: JSON.stringify(payload) }))
          if (result.id !== row.id) throw new VoiceError('voice_publication_identity_mismatch')
          this.store.db.query(`UPDATE ${row.table} SET state='published' WHERE id=?`).run(row.id)
        } catch { this.store.db.query(`UPDATE ${row.table} SET state='uncertain' WHERE id=?`).run(row.id) }
        finally { this.envelopeId = null }
      })
    }
  }
}

export interface CallbackPhone { present(channel: string): Promise<boolean>; originate(channel: string, endpoint: string, operator: string, callback: string): Promise<void> }

export class VoiceCallbacks {
  constructor(readonly store: VoiceStore, readonly read: PolicyReader, readonly phone: CallbackPhone, readonly now = Date.now, readonly checkWork: (operator:string,work:number)=>Promise<void> = async()=>{throw new VoiceError('voice_project_scope_unavailable')}) {}
  async tick(): Promise<void> {
    const policy = await this.read()
    const now = this.now()
    const due=this.store.due(now)
    // An ARI outage leaves the claim intact. It never means the phone is absent.
    for (const row of this.store.callbacksInFlight()) this.store.reconcileCallback(row.id, await this.phone.present(row.channel!), now, policy)
    if (!policy.callbacks.enabled || !callbackWindow(policy, now)) return
    for (const row of due) {
      const operator = operatorPolicy(policy, row.operator)
      if(!operator.allowedPeers.includes(row.peer))continue
      await this.checkWork(row.operator,row.work)
      const contact = policy.contacts.find(c => c.id === operator.callbackContact)
      if (!contact) continue
      const count = (this.store.db.query('SELECT count(*) AS n FROM calls WHERE closed=0').get() as { n: number }).n + this.store.callbacksInFlight().length
      if (count >= policy.limits.maxConcurrentCalls) return
      // A rolling 24-hour budget prevents timezone and daylight-saving changes from multiplying authority.
      const claimed = this.store.claimCallback(row.id, now, now - CALLBACK_BUDGET_WINDOW_MS, policy)
      if (claimed) {
        try { await this.phone.originate(claimed.channel!, contact.endpoint, row.operator, row.id) }
        catch { this.store.audit('callback_origination_uncertain', row.id, now) }
      }
    }
  }
}
