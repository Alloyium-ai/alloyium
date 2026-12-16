import { z } from 'zod'
import { digest } from './quant_research_contract.ts'

export const sha256 = z.string().regex(/^[a-f0-9]{64}$/)
const id = z.string().regex(/^[a-zA-Z0-9_-]{1,128}$/)
const text = z.string().min(1).max(1024)
const time = z.string().datetime({ offset: true })
export const artifactReference = z.object({ uri: text, sha256 }).strict()
export const researchPlanSchema = z.object({
  schema: z.literal('alloyium.quant-research.plan.v1'), conversationId: id,
  candidate: z.object({ sourceId: id, id, version: sha256, evidenceHash: sha256 }).strict(),
  hypothesis: z.string().min(20).max(1024), evidence: z.array(artifactReference).min(1).max(16),
  sourceCommit: z.string().regex(/^(?:[a-f0-9]{40}|[a-f0-9]{64})$/), sourceHash: sha256,
  imageDigest: z.string().max(512).regex(/^[a-z0-9.-]+(?::[0-9]+)?\/[a-z0-9_./-]+@sha256:[a-f0-9]{64}$/),
  data: z.object({ snapshotId: id, sha256, scope: z.literal('research'), sealed: z.literal(false) }).strict(),
  workerTemplate: id, modelId: id, searchSpace: id,
  parameters: z.record(id, z.object({ min: z.number().finite(), max: z.number().finite() }).strict()
    .refine(value => value.min <= value.max)).refine(value => Object.keys(value).length <= 32),
  budget: z.object({ trials: z.number().int().min(1).max(128), cpuSeconds: z.number().int().min(1).max(86400),
    gpuSeconds: z.number().int().min(0).max(86400), memoryBytes: z.number().int().min(1).max(512 * 1024 ** 3) }).strict(),
  acceptance: z.array(text).min(1).max(16),
  evaluation: z.object({ kind: z.enum(['train', 'backtest', 'analyze']),
    metric: z.string().regex(/^[a-zA-Z0-9_]{1,80}$/), direction: z.enum(['>', '>=', '<', '<=']),
    value: z.number().finite(), confidence: z.number().min(0).max(1) }).strict(),
  createdAt: time, expiresAt: time,
  parentPlanHash: sha256.nullable(), capitalAuthorized: z.literal(false), promotionAuthorized: z.literal(false),
}).strict().refine(plan => Date.parse(plan.createdAt) < Date.parse(plan.expiresAt), 'invalid_plan_lifetime')
export type ResearchPlan = z.infer<typeof researchPlanSchema>
export const operatorDecisionSchema = z.object({
  schema: z.literal('alloyium.quant-research.decision.v1'), conversationId: id, planHash: sha256,
  decision: z.enum(['approve', 'reject']), reason: text,
}).strict()
export type OperatorDecision = z.infer<typeof operatorDecisionSchema>
export const controllerReceiptSchema = z.object({
  schema: z.literal('alloyium.quant-research.controller-receipt.v1'), planHash: sha256, requestId: id,
  jobId: id.nullable(), state: z.enum(['denied', 'waiting', 'running', 'failed', 'completed']),
  reason: text, receiptId: id, artifacts: z.array(artifactReference).max(32),
  metrics: z.record(z.string().max(80), z.number().finite()), at: time,
  progress: z.object({ observedAt: time, heartbeatAt: time }).strict().optional(),
  evaluationCompleted: z.boolean(), scientificQualified: z.boolean(),
  bitunixAssessed: z.boolean(), paperEligible: z.boolean(), capitalAuthorized: z.literal(false),
}).strict().refine(value => value.state !== 'completed' || (value.evaluationCompleted && value.artifacts.length > 0), 'terminal_artifacts_required')
export type ControllerReceipt = z.infer<typeof controllerReceiptSchema>
export type ApprovedRequest = {
  schema: 'alloyium.quant-research.approved-request.v1'; requestId: string; planHash: string; plan: ResearchPlan
  approval: { operatorId: string; envelopeId: string; at: string; decision: OperatorDecision }
}
export interface ResearchController {
  /** Existing controller owns idempotent admission, templates, ledger, leases and dispatch. */
  submit(request: ApprovedRequest): Promise<ControllerReceipt | null>
  receipt(requestId: string, planHash: string): Promise<ControllerReceipt | null>
}
export const planHash = (plan: ResearchPlan): string => digest(researchPlanSchema.parse(plan))
export const requestId = (hash: string): string => 'review_' + sha256.parse(hash)
