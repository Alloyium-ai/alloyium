import { z } from 'zod'
import { canonical, digest } from './quant_research_contract.ts'
import { ResearchActionStore } from './quant_research_action_store.ts'
import { controllerReceiptSchema, operatorDecisionSchema, planHash, requestId, researchPlanSchema,
  type ApprovedRequest, type ControllerReceipt, type ResearchController, type ResearchPlan } from './quant_research_action_contract.ts'

export type CandidateBinding = { version: string; evidenceHash: string; dataHash: string; sourceHash: string; stale: boolean }
export type ActionPolicy = { operators: string[]; templates: string[]; images: string[]; datasets: string[];
  maxTrials: number; maxCpuSeconds: number; maxGpuSeconds: number; maxMemoryBytes: number; maxPlanSeconds: number }
type Options = { store: ResearchActionStore; readPolicy: () => Promise<ActionPolicy | null>;
  candidate: (source: string, id: string) => Promise<CandidateBinding | null>; controller: ResearchController; now?: () => Date }
const noteSchema = z.object({ conversationId: z.string().regex(/^[a-zA-Z0-9_-]{1,128}$/),
  text: z.string().min(1).max(2048), evidence: z.array(z.object({ uri: z.string().max(1024), sha256: z.string().regex(/^[a-f0-9]{64}$/) }).strict()).min(1).max(16),
  pending: z.boolean() }).strict()

/** Models propose and query. Only a verified direct operator envelope records approval. */
export class QuantResearchActions {
  constructor(private readonly options: Options) {}
  private now(): Date { return this.options.now?.() ?? new Date() }
  private async validate(plan: ResearchPlan): Promise<void> {
    const policy = await this.options.readPolicy()
    if (!policy) throw new Error('actions_not_enrolled')
    const now = this.now().getTime()
    if (Date.parse(plan.createdAt) > now || Date.parse(plan.expiresAt) <= now
      || Date.parse(plan.expiresAt) - Date.parse(plan.createdAt) > policy.maxPlanSeconds * 1000) throw new Error('plan_stale')
    if (!policy.templates.includes(plan.workerTemplate) || !policy.images.includes(plan.imageDigest)
      || !policy.datasets.includes(plan.data.snapshotId)) throw new Error('plan_scope_denied')
    if (plan.budget.trials > policy.maxTrials || plan.budget.cpuSeconds > policy.maxCpuSeconds
      || plan.budget.gpuSeconds > policy.maxGpuSeconds || plan.budget.memoryBytes > policy.maxMemoryBytes) throw new Error('plan_budget_denied')
    const candidate = await this.options.candidate(plan.candidate.sourceId, plan.candidate.id)
    if (!candidate || candidate.stale) throw new Error('candidate_stale_or_missing')
    if (candidate.version !== plan.candidate.version || candidate.evidenceHash !== plan.candidate.evidenceHash
      || candidate.dataHash !== plan.data.sha256) throw new Error('candidate_changed')
  }
  async propose(raw: unknown): Promise<{ planHash: string; state: string }> {
    const plan = researchPlanSchema.parse(raw)
    await this.validate(plan)
    const hash = planHash(plan)
    return this.options.store.transaction(() => {
      if (this.options.store.plan(hash)) return { planHash: hash, state: this.options.store.plan(hash).state }
      if (plan.parentPlanHash) {
        const parent = this.options.store.plan(plan.parentPlanHash)
        if (!parent || parent.conversation !== plan.conversationId || !['proposed', 'approved', 'rejected'].includes(parent.state)) throw new Error('revision_parent_invalid')
        this.options.store.update(parent.hash, 'superseded', this.now().toISOString())
      }
      this.options.store.insert(hash, plan.conversationId, plan, this.now().toISOString())
      return { planHash: hash, state: 'proposed' }
    })
  }
  /** Called from core delivery after signature verification, never from tools/call. */
  async operatorMessage(content: string, attrs: Record<string, string>): Promise<unknown | null> {
    if (!content.startsWith('{')) return null
    let raw: unknown
    try { raw = JSON.parse(content) } catch { return null }
    if ((raw as any)?.schema !== 'alloyium.quant-research.decision.v1') return null
    const decision = operatorDecisionSchema.parse(raw)
    const policy = await this.options.readPolicy()
    if (!policy || attrs.feed !== 'a2a' || attrs.kind !== 'direct' || attrs.type !== 'request'
      || !policy.operators.includes(attrs.from) || !attrs.id || !attrs.ts || attrs.thread !== decision.conversationId) throw new Error('operator_authority_denied')
    const timestamp = Date.parse(attrs.ts)
    if (!Number.isFinite(timestamp) || timestamp > this.now().getTime() || this.now().getTime() - timestamp > 300_000) throw new Error('operator_message_stale')
    const row = this.options.store.plan(decision.planHash)
    if (!row || row.conversation !== decision.conversationId) throw new Error('plan_not_found')
    if (decision.decision === 'approve') await this.validate(researchPlanSchema.parse(JSON.parse(row.body)))
    return this.options.store.transaction(() => {
      const prior = this.options.store.decision(attrs.id)
      const body = { operatorId: attrs.from, envelopeId: attrs.id, at: attrs.ts, decision }
      if (prior) {
        if (prior.body !== canonical(body)) throw new Error('operator_replay_changed')
        return { planHash: row.hash, state: this.options.store.plan(row.hash).state, duplicate: true }
      }
      const current = this.options.store.plan(row.hash)
      if (!['proposed', 'approved'].includes(current.state)) throw new Error('plan_decision_closed')
      this.options.store.insertDecision(attrs.id, row.hash, body)
      const state = decision.decision === 'approve' ? 'approved' : 'rejected'
      this.options.store.update(row.hash, state, this.now().toISOString(), body)
      return { planHash: row.hash, state }
    })
  }
  async dispatch(hash: string): Promise<unknown> {
    const row = this.options.store.plan(hash)
    if (!row || !['approved', 'submitting', 'submitted', 'waiting', 'running', 'failed', 'completed', 'denied'].includes(row.state)) throw new Error('plan_unapproved')
    if (row.receipt && ['failed', 'completed', 'denied'].includes(row.state)) return this.comparison(row)
    if (['submitting', 'submitted', 'waiting', 'running'].includes(row.state)) {
      const receipt = await this.options.controller.receipt(requestId(hash), hash)
      if (receipt) { this.acceptReceipt(hash, receipt); return this.comparison(this.options.store.plan(hash)) }
    }
    const plan = researchPlanSchema.parse(JSON.parse(row.body))
    await this.validate(plan)
    const approval = JSON.parse(row.approval)
    if (approval.decision.planHash !== hash || approval.decision.decision !== 'approve' || planHash(plan) !== hash) throw new Error('approval_changed')
    const policy = await this.options.readPolicy()
    if (!policy?.operators.includes(approval.operatorId)) throw new Error('operator_authority_revoked')
    const request: ApprovedRequest = { schema: 'alloyium.quant-research.approved-request.v1', requestId: requestId(hash), planHash: hash, plan, approval }
    // Persist before network I/O. Recovery uses the exact same controller request identity.
    this.options.store.transaction(() => {
      const current = this.options.store.plan(hash)
      if (!['approved', 'submitting', 'submitted', 'waiting', 'running'].includes(current.state)
        || current.approval !== row.approval) throw new Error('approval_changed')
      this.options.store.update(hash, 'submitting', this.now().toISOString())
    })
    const recovered = await this.options.controller.receipt(request.requestId, hash)
    const receipt = recovered ?? await this.options.controller.submit(request)
    if (receipt) this.acceptReceipt(hash, receipt)
    else this.options.store.update(hash, 'submitted', this.now().toISOString())
    return this.comparison(this.options.store.plan(hash))
  }
  async refresh(hash: string): Promise<unknown> {
    const row = this.options.store.plan(hash)
    if (!row) throw new Error('plan_not_found')
    if (['submitting', 'submitted', 'waiting', 'running'].includes(row.state)) {
      const receipt = await this.options.controller.receipt(requestId(hash), hash)
      if (receipt) this.acceptReceipt(hash, receipt)
    }
    return this.comparison(this.options.store.plan(hash))
  }
  private acceptReceipt(hash: string, raw: ControllerReceipt): void {
    const receipt = controllerReceiptSchema.parse(raw)
    if (receipt.planHash !== hash || receipt.requestId !== requestId(hash)) throw new Error('controller_receipt_mismatch')
    const row = this.options.store.plan(hash)
    if (row.receipt) {
      const prior = controllerReceiptSchema.parse(JSON.parse(row.receipt))
      if (prior.jobId && receipt.jobId !== prior.jobId) throw new Error('controller_job_changed')
      if (['failed', 'completed', 'denied'].includes(prior.state) && canonical(prior) !== canonical(receipt)) throw new Error('controller_terminal_changed')
      if (Date.parse(receipt.at) < Date.parse(prior.at)) throw new Error('controller_receipt_stale')
    }
    this.options.store.update(hash, receipt.state, this.now().toISOString(), undefined, receipt)
  }
  private comparison(row: any): unknown {
    const plan = researchPlanSchema.parse(JSON.parse(row.body))
    return { planHash: row.hash, state: row.state, publicationConfirmed: row.state === 'submitted' || !!row.receipt,
      admissionConfirmed: !!row.receipt && JSON.parse(row.receipt).state !== 'denied', originalEvidence: plan.evidence,
      followup: row.receipt ? JSON.parse(row.receipt) : null, qualification: false, capitalAuthorized: false }
  }
  remember(raw: unknown): unknown {
    const note = noteSchema.parse(raw)
    const id = digest(note)
    this.options.store.remember(id, note.conversationId, note)
    return { id, pending: note.pending }
  }
  recall(conversation: string): unknown { return this.options.store.recall(noteSchema.shape.conversationId.parse(conversation)) }
}
