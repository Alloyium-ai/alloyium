import { z } from 'zod'
import { bindDirectRequester, type RuntimeConfigResolver } from '../runtime/runtime_config_plane.ts'

// This is the signed configuration protocol key, not a deployment default.
export const QUANT_RESEARCH_CONFIG_KEY = 'quant-research.v1'
export const quantResearchConfigSchema = z.object({
  enabled: z.boolean(),
  allowedReaders: z.array(z.string().regex(/^[a-z0-9-]{1,64}$/)).max(128),
  snapshotUrl: z.url().refine(value => {
    const url = new URL(value)
    return ['http:', 'https:'].includes(url.protocol) && !url.username && !url.password
      && !url.search && !url.hash
  }),
  timeoutMs: z.number().int().min(100).max(5000),
  maxBytes: z.number().int().min(1024).max(2 * 1024 * 1024),
}).strict()
export type QuantResearchConfiguration = z.infer<typeof quantResearchConfigSchema>

/** Missing, stale, fallback, malformed, or unauthorized configuration disables access. */
export async function readQuantResearchConfiguration(resolver: RuntimeConfigResolver | null,
  requesterId: string): Promise<QuantResearchConfiguration | null> {
  if (!resolver) return null
  const result = await resolver.config({ requester: bindDirectRequester(requesterId), key: QUANT_RESEARCH_CONFIG_KEY, target: requesterId,
    signal: AbortSignal.timeout(5000), deadlineRequired: true })
  if (!result.found || result.stale || result.fallback) return null
  const parsed = quantResearchConfigSchema.safeParse(result.value)
  if (!parsed.success || !parsed.data.enabled || !parsed.data.allowedReaders.includes(requesterId)) return null
  return parsed.data
}
