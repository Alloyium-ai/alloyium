import { z } from 'zod'

/**
 * The bounds of the stale-marker evidence of one role. Each value is a signed lifecycle setting
 * (`lifecycle.evidence`). A missing or malformed section refuses the read.
 * - `fold_at_files`: the number of loose archive files at which a start folds them into one bundle.
 * - `warn_bytes`: the evidence size from which each start reports a warning and the archive rate rule applies.
 * - `max_bytes`: the evidence size at which a start holds with `archive_full`.
 * - `min_archive_interval_ms`: the least time between two archives of one role at or above `warn_bytes`.
 */
const boundsSchema = z.strictObject({
  fold_at_files: z.number().int().min(2).max(1024),
  warn_bytes: z.number().int().positive().max(Number.MAX_SAFE_INTEGER),
  max_bytes: z.number().int().positive().max(Number.MAX_SAFE_INTEGER),
  min_archive_interval_ms: z.number().int().positive().max(2_147_483_647),
}).refine(value => value.warn_bytes < value.max_bytes, { message: 'companion_lifecycle_evidence_bounds' })
export const lifecycleEvidenceSchema = z.unknown().transform((value, ctx) => {
  const parsed = boundsSchema.safeParse(value)
  if (!parsed.success) { ctx.addIssue({ code: 'custom', message: 'companion_lifecycle_evidence_required' }); return z.NEVER }
  return parsed.data
})
export type LifecycleEvidence = z.infer<typeof lifecycleEvidenceSchema>

/** Refuse missing or malformed signed bounds with one fixed reason. */
export function lifecycleEvidence(configured?: unknown): LifecycleEvidence {
  const parsed = lifecycleEvidenceSchema.safeParse(configured)
  if (!parsed.success) throw new Error('companion_lifecycle_evidence_required')
  return parsed.data
}
