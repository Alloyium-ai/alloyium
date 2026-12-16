import { z } from 'zod'
import { isResearchReviewerPeer, RESEARCH_REVIEWER_PEER_ID } from './research_reviewer_peers.ts'
import { openLiveConfig } from '../runtime/live_config_bootstrap.ts'
import { bindDirectRequester, type RuntimeConfigResolver } from '../runtime/runtime_config_plane.ts'
import { coreOperationsSchema } from '../runtime/core_operation_runtime_config.ts'

export const RESEARCH_CORE_KEY = 'quant-research.core.v1'
export const researchCoreSchema = z.object({
  schema: z.literal('alloyium.quant-research.core.v1'), enabled: z.boolean(),
  peerId: z.string().refine(isResearchReviewerPeer), coreId: z.string().regex(/^[a-z0-9-]{1,64}$/),
  socketDir: z.literal('/run/a2a-core'), transportAuth: z.literal('none'),
  sendBytes: z.number().int().min(1).max(262144), requestTimeoutMs: z.number().int().min(100).max(60000),
  operations: coreOperationsSchema,
}).strict()
export type ResearchCoreConfiguration = z.infer<typeof researchCoreSchema>

/** Read the existing signed configuration plane without a general worker-launcher topology. */
export async function readResearchCoreConfiguration(resolver: RuntimeConfigResolver, requester: string,
  signal: AbortSignal = AbortSignal.timeout(5000), peerId = RESEARCH_REVIEWER_PEER_ID): Promise<ResearchCoreConfiguration> {
  const result = await resolver.verifiedConfig({ requester: bindDirectRequester(requester), key: RESEARCH_CORE_KEY,
    target: peerId, signal, deadlineRequired: true })
  if (!result.found || result.stale || result.fallback || result.wildcard_match || result.source !== 'redis') throw new Error('research_core_configuration_required')
  const config = researchCoreSchema.parse(result.value)
  if (!config.enabled || config.coreId !== requester || config.peerId !== peerId) throw new Error('research_core_identity_required')
  return config
}

/** The private bootstrap supplies only enrolled consumer identity and Vault file references. */
export function openResearchCoreReader(path: string, peerId = RESEARCH_REVIEWER_PEER_ID) {
  const consumer = openLiveConfig(path, { requireLiveSourceObservation: true })
  if (consumer.deploymentId !== 'dev') { consumer.close(); throw new Error('research_core_dev_required') }
  return { resolver: consumer.resolver, requesterId: consumer.requesterId, close: consumer.close,
    read: () => readResearchCoreConfiguration(consumer.resolver, consumer.requesterId, undefined, peerId) }
}
