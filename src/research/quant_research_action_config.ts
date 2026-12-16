import { z } from 'zod'
import { bindDirectRequester, type RuntimeConfigResolver } from '../runtime/runtime_config_plane.ts'
export const QUANT_RESEARCH_ACTION_KEY = 'quant-research.actions.v1'
const path = z.string().min(1).max(1024).refine(value => value.startsWith('/') && !value.split('/').includes('..'))
export const actionConfigSchema = z.object({
  enabled: z.boolean(), dispatchEnabled: z.boolean(), peerId: z.string().regex(/^[a-z0-9-]{1,64}$/),
  operators: z.array(z.string().regex(/^[a-z0-9-]{1,64}$/)).min(1).max(16),
  requesters: z.array(z.string().regex(/^[a-z0-9-]{1,64}$/)).min(1).max(16).optional(),
  templates: z.array(z.string().max(128)).max(64), images: z.array(z.string().max(512)).max(64),
  datasets: z.array(z.string().max(128)).max(64), statePath: path,
  controller: z.object({ requests: path, receipts: path, signingKeyFile: path, maxActiveRequests: z.number().int().min(1).max(128),
    progress: z.object({ ledgerRoot: path, outputRoot: path, maxAgeSeconds: z.number().int().min(1).max(300) }).strict().optional(), maxBytes: z.number().int().min(1024).max(131072) }).strict(),
  maxTrials: z.number().int().min(1).max(128), maxCpuSeconds: z.number().int().min(1).max(86400),
  maxGpuSeconds: z.number().int().min(0).max(86400), maxMemoryBytes: z.number().int().min(1).max(512 * 1024 ** 3),
  maxPlanSeconds: z.number().int().min(1).max(86400),
}).strict().refine(value => !value.requesters || value.operators.every(operator => value.requesters!.includes(operator)), 'research_operators_require_request_access')
export type ResearchActionConfig = z.infer<typeof actionConfigSchema>
export async function readResearchActionConfig(resolver: RuntimeConfigResolver | null, requesterId: string): Promise<ResearchActionConfig | null> {
  if (!resolver) return null
  const result = await resolver.config({ requester: bindDirectRequester(requesterId), key: QUANT_RESEARCH_ACTION_KEY, target: requesterId,
    signal: AbortSignal.timeout(5000), deadlineRequired: true })
  if (!result.found || result.stale || result.fallback) return null
  let value = result.value as any
  if (value?.controller?.admissionFile !== undefined && value.controller.signingKeyFile === undefined) {
    const { admissionFile, ...controller } = value.controller
    value = { ...value, controller: { ...controller, signingKeyFile: admissionFile } }
  }
  const parsed = actionConfigSchema.safeParse(value)
  return parsed.success && parsed.data.enabled && parsed.data.peerId === requesterId ? parsed.data : null
}
