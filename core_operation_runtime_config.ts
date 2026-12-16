import { z } from 'zod'
import { bindDirectRequester, type RuntimeConfigResolver } from './runtime_config_plane.ts'

// Versioned configuration key is a protocol identifier, not a deployment default.
export const CORE_OPERATIONS_KEY = 'core.operations.v1'
// JS timers accept signed 32-bit milliseconds; counts must be exactly representable.
const timerMs = z.number().int().positive().max(2 ** 31 - 1)
export const coreOperationsSchema = z.object({
  coreBeatMs: z.number().int().nonnegative().max(2 ** 31 - 1),
  pendingInjectCap: z.number().int().positive().max(Number.MAX_SAFE_INTEGER),
  refreshIntervalMs: timerMs,
}).strict()
export type CoreOperations = z.infer<typeof coreOperationsSchema>

/** Resolve typed operational settings from a fresh, authenticated audited revision. */
export async function readCoreOperations(resolver: RuntimeConfigResolver, requesterId: string): Promise<CoreOperations> {
  const result = await resolver.config({ requester: bindDirectRequester(requesterId), key: CORE_OPERATIONS_KEY })
  if (!result.found || result.stale || result.fallback) throw new Error('core_operations_live_config_required')
  return coreOperationsSchema.parse(result.value)
}
