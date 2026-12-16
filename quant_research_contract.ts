import { createHash } from 'node:crypto'
import { z } from 'zod'
import { candidateEvidenceSchema } from './quant_research_evidence_contract.ts'

export const RESEARCH_SCHEMA = 'alloyium.quant-research.snapshot.v1'
const hash = z.string().regex(/^[a-f0-9]{64}$/)
const stamp = z.string().datetime({ offset: true })
const text = z.string().max(512)
export const axisSchema = z.object({
  state: text, reason: text, asOf: stamp.nullable(),
}).strict()
export const recordSchema = z.object({
  id: text, sourceId: text, kind: z.enum(['cycle', 'job', 'manual']), nightDate: z.string().nullable(),
  startedAt: stamp.nullable(), finishedAt: stamp.nullable(), unitStartedAt: stamp.nullable(), unitFinishedAt: stamp.nullable(), observedAt: stamp,
  status: z.enum(['completed', 'partial', 'failed', 'killed', 'missing', 'running', 'skipped', 'no_op', 'unknown']),
  planner: axisSchema, execution: axisSchema, scientific: axisSchema, gate: axisSchema,
  plannerRounds: z.array(z.object({
    id: text, proposed: z.number().int().nonnegative().nullable(), evaluated: z.number().int().nonnegative().nullable(),
    state: z.enum(['failed', 'recorded', 'unknown']), reason: text, finishedAt: stamp.nullable(),
  }).strict()).max(64),
  newTrials: z.number().int().nonnegative().nullable(), launchedJobs: z.number().int().nonnegative().nullable(),
  proposals: z.number().int().nonnegative().nullable(),
  proposalDetails: z.array(z.object({ id: text, modelId: text, accepted: z.boolean().nullable(), executable: z.boolean().nullable(), reason: text }).strict()).max(32),
  codeHash: text.nullable(), dataHash: hash.nullable(), receiptHash: hash,
  artifacts: z.array(z.object({ path: text, sha256: hash })).max(32),
  metrics: z.record(z.string(), z.number().finite()),
  candidates: z.array(z.object({
    trialId: text, origin: z.enum(['new', 'reassessed', 'unknown']), verdict: text,
    title: text, metrics: z.record(z.string(), z.number().finite()),
    humanReviewOnly: z.literal(true), evidence: candidateEvidenceSchema.optional(),
  }).strict()).max(16),
  links: z.array(z.string().max(1024)).max(16),
  qualification: z.literal(false), capitalAuthorized: z.literal(false),
}).strict()
export type ResearchRecord = z.infer<typeof recordSchema>
export const snapshotSchema = z.object({
  schema: z.literal(RESEARCH_SCHEMA), snapshotId: hash, generatedAt: stamp, freshUntil: stamp,
  sourceWatermark: stamp.nullable(), contentSha256: hash,
  sources: z.array(z.object({
    id: text, state: z.enum(['fresh', 'stale', 'missing', 'error']), observedAt: stamp,
    watermark: stamp.nullable(), expectedNight: z.string().nullable(), errorCode: text.nullable(), schedule: text.nullable(),
    ui: z.object({ url: text, state: text, observedAt: stamp }).nullable(),
    coverage: z.object({ rows: z.number().int().min(0).max(32), maxRows: z.number().int().min(1).max(32), limitReached: z.boolean() }).strict().optional(),
    notifier: z.enum(['delivery_confirmed', 'configured_delivery_unverified', 'missing', 'unknown']),
  }).strict()).max(16),
  records: z.array(recordSchema).max(128),
  reviewQueue: z.array(z.object({
    sourceId: text.optional(), recordId: text, trialId: text.nullable(), priority: z.enum(['failure', 'candidate', 'integration', 'evidence']),
    reasons: z.array(text).max(16), artifactHash: hash,
  }).strict()).max(128),
  changes: z.array(z.object({ id: text, sourceId: text.optional(), change: z.enum(['added', 'changed', 'absent']) })).max(256),
  criteria: z.object({ id: text, requireDataHashForCandidate: z.boolean(), requirePassedGateForCandidate: z.boolean() }).strict(),
  untrustedText: z.literal(true), readOnly: z.literal(true), researchOnly: z.literal(true),
}).strict()
export type ResearchSnapshot = z.infer<typeof snapshotSchema>

/** Canonical, finite-only JSON supplies deterministic receipt and view identities. */
export function canonical(value: unknown): string {
  if (value === null || typeof value !== 'object') {
    if (typeof value === 'number' && !Number.isFinite(value)) throw new Error('nonfinite_json')
    return JSON.stringify(value)
  }
  if (Array.isArray(value)) return '[' + value.map(canonical).join(',') + ']'
  return '{' + Object.entries(value as Record<string, unknown>).sort(([a], [b]) => a < b ? -1 : a > b ? 1 : 0)
    .map(([key, item]) => JSON.stringify(key) + ':' + canonical(item)).join(',') + '}'
}
export function digest(value: unknown): string {
  return createHash('sha256').update(canonical(value)).digest('hex')
}
export function bytesHash(value: Uint8Array | string): string {
  return createHash('sha256').update(value).digest('hex')
}
export function validateSnapshot(raw: string, maxBytes: number): ResearchSnapshot {
  if (Buffer.byteLength(raw) > maxBytes) throw new Error('snapshot_too_large')
  const result = snapshotSchema.parse(JSON.parse(raw))
  const { contentSha256, snapshotId, ...body } = result
  if (contentSha256 !== digest(body) || snapshotId !== contentSha256) throw new Error('snapshot_digest_mismatch')
  return result
}

/** Treat secret-shaped strings and embedded instructions as data, never executable content. */
export function safeText(value: unknown, cap = 256): string {
  if (typeof value !== 'string') return ''
  return value.slice(0, 4096)
    .replace(/(https?:\/\/)[^/\s:@]{1,128}:[^@\s]{1,512}@/gi, '$1[redacted]@')
    .replace(/(?:postgres(?:ql)?|redis|nats):\/\/[^\s]{1,2048}/gi, '[redacted]')
    .replace(/https?:\/\/[^\s]{0,300}discord[^\s]{0,100}\/api\/webhooks\/[^\s]{1,2048}/gi, '[redacted]')
    .replace(/(?:bearer|basic)\s+[A-Za-z0-9+/_=.-]{1,2048}/gi, '[redacted]')
    .replace(/\b(?:password|token|secret|api[_-]?key|authorization)\s*[:=]\s*[^\s]{1,2048}/gi, '[redacted]')
    .replace(/[\x00-\x1f]/g, ' ').slice(0, cap)
}
export function timestamp(value: unknown): string | null {
  if (typeof value !== 'string' || !/(Z|[+-]\d\d:\d\d)$/.test(value)) return null
  const ms = Date.parse(value)
  return Number.isFinite(ms) ? new Date(ms).toISOString() : null
}
export function count(value: unknown): number | null {
  return typeof value === 'number' && Number.isSafeInteger(value) && value >= 0 ? value : null
}
export function metrics(value: Record<string, unknown>, names: string[]): Record<string, number> {
  return Object.fromEntries(names.filter(name => typeof value[name] === 'number' && Number.isFinite(value[name]))
    .map(name => [name, value[name] as number]))
}

/** Scrub text a second time at the tool boundary, even for a well-hashed external document. */
export function redactValue(value: unknown): unknown {
  if (typeof value === 'string') return safeText(value, 1024)
  if (Array.isArray(value)) return value.map(redactValue)
  if (value && typeof value === 'object') return Object.fromEntries(Object.entries(value).map(([key, item]) => [key, redactValue(item)]))
  return value
}
