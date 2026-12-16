import { integrationRecord } from '../../portable/settings.ts'
import { bindDirectRequester, type RuntimeConfigResolver } from '../runtime/runtime_config_plane.ts'
import { z } from 'zod'

// JavaScript timers use signed 32-bit milliseconds; count fields must remain safe integers.
const count = z.number().int().positive().max(Number.MAX_SAFE_INTEGER)
export const epicReadLimitsSchema = z.object({
  pageSize: count,
  maxRequests: count,
  maxBytes: count,
  maxCrawls: count,
  deadlineMs: z.number().int().positive().max(2 ** 31 - 1),
}).strict()
export type EpicReadLimits = z.infer<typeof epicReadLimitsSchema>

// This versioned key is a protocol identifier shared by every managed entrypoint.
export const TASKBOARD_EPIC_READ_KEY = 'taskboard.epic-read.v1'

/** Read epic limits per call and propagate the caller's bounded configuration deadline. */
export async function readTaskboardEpicLimits(resolver: RuntimeConfigResolver | null, requesterId: string, signal?: AbortSignal): Promise<EpicReadLimits | null> {
  if (!resolver) return null
  const requester = bindDirectRequester(requesterId)
  const result = await resolver.config({ requester, key: TASKBOARD_EPIC_READ_KEY, ...(signal ? { signal, deadlineRequired: true } : {}) })
  if (result.found) {
    if (result.stale || result.fallback) return null
    const parsed = epicReadLimitsSchema.safeParse(result.value)
    return parsed.success ? parsed.data : null
  }
  // Public integrations already enroll the same limits in their signed document.
  const integrations = await resolver.config({ requester, key: integrationRecord, ...(signal ? { signal, deadlineRequired: true } : {}) })
  if (!integrations.found || integrations.stale || integrations.fallback) return null
  const parsed = epicReadLimitsSchema.safeParse((integrations.value as any)?.taskboard?.epicReadLimits)
  return parsed.success ? parsed.data : null
}
