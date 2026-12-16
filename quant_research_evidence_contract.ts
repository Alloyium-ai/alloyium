import { z } from 'zod'

const nullableNumber = z.number().finite().nullable()
const nullableText = z.string().max(1024).nullable()
export const candidateEvidenceSchema = z.object({
  dataInputs: z.array(z.object({ id: z.string().max(512), sha256: nullableText, expectedSha256: nullableText, hashMethod: nullableText,
    rows: z.number().int().nonnegative().nullable(), start: nullableText, end: nullableText }).strict()).max(32).optional(),
  aggregation: nullableText.optional(), comparisonState: nullableText.optional(), sourceRevision: nullableText.optional(), historicalOrigin: nullableText.optional(), candidateVersion: nullableText, sourceHash: nullableText, dataHash: nullableText,
  artifactHash: nullableText, sampleUnit: z.enum(['trades', 'samples', 'unknown']), sampleSize: z.number().int().nonnegative().nullable(),
  winratePercent: nullableNumber, sharpe: nullableNumber, reviewThreshold: z.boolean(),
  interval: nullableText, metricValidity: nullableText, metricVersion: nullableText, outOfSample: nullableText, baseline: nullableText,
  validation: nullableText, confidenceInterval: z.tuple([z.number().finite(), z.number().finite()]).nullable(),
  grossReturn: nullableNumber,
  costs: z.object({ tradingFeeBps: z.literal(0), reportedFeeBps: nullableNumber,
    fundingBps: nullableNumber, spreadBps: nullableNumber, slippageBps: nullableNumber,
    executionBps: nullableNumber, policy: z.literal('operator_bitunix_zero_trading_fee') }).strict(),
  freshness: z.enum(['fresh', 'stale', 'unknown']).optional(),
  reasons: z.array(z.string().max(512)).max(24),
}).strict()
export type CandidateEvidence = z.infer<typeof candidateEvidenceSchema>
