import { z } from 'zod'
import { bindDirectRequester, type RuntimeConfigResolver } from '../runtime/runtime_config_plane.ts'

// Signed configuration protocol keys, not deployment defaults.
export const RESULTS_INDEXER_KEY = 'research-results.indexer.v1'
export const RESULTS_TOOLS_KEY = 'research-results.tools.v1'

// Validation bound, not a tunable: the shortest interval any configuration may request.
export const INDEXER_MIN_INTERVAL_MS = 60_000
const path = z.string().regex(/^\/[A-Za-z0-9._\/-]{1,1024}$/).refine(value => !value.split('/').includes('..'))
const peer = z.string().regex(/^[a-z0-9-]{1,64}$/)

export const indexerConfigSchema = z.object({
  schema: z.literal('alloyium.research-results.indexer.v1'), enabled: z.boolean(), indexPath: path,
  intervalMs: z.number().int().min(INDEXER_MIN_INTERVAL_MS).max(86_400_000),
  systemA: z.object({ enabled: z.boolean(), backupDir: path, trialsDir: path, reportsDir: path,
    maxTrials: z.number().int().min(1).max(100_000), maxReports: z.number().int().min(1).max(1000),
    maxReportBytes: z.number().int().min(1024).max(64 * 1024 * 1024), maxMetrics: z.number().int().min(1).max(1000) }).strict(),
  systemB: z.object({ enabled: z.boolean(), stateDir: path, maxJobs: z.number().int().min(1).max(10_000),
    maxModelRuns: z.number().int().min(1).max(100_000), maxFileBytes: z.number().int().min(1024).max(64 * 1024 * 1024),
    maxMetrics: z.number().int().min(1).max(1000) }).strict(),
  auto: z.object({ enabled: z.boolean(), uriFile: path.refine(value => value.startsWith('/run/secrets/')),
    database: z.string().regex(/^[A-Za-z0-9_-]{1,64}$/), maxRows: z.number().int().min(1).max(100_000),
    timeoutMs: z.number().int().min(100).max(60_000) }).strict(),
  catalog: z.object({ enabled: z.boolean(), pointerPath: path, maxBytes: z.number().int().min(1024).max(1024 * 1024 * 1024),
    sources: z.array(z.enum(['autoresearch', 'btf', 'altcoin'])).max(3), roles: z.array(z.string().regex(/^[a-z_]{1,32}$/)).max(16),
    maxRecords: z.number().int().min(1).max(1_000_000) }).strict(),
}).strict()
export type IndexerConfiguration = z.infer<typeof indexerConfigSchema>

export const toolsConfigSchema = z.object({
  schema: z.literal('alloyium.research-results.tools.v1'), enabled: z.boolean(), readers: z.array(peer).max(128),
  requesters: z.array(peer).max(128), maxPendingRequests: z.number().int().min(1).max(4096), indexPath: path, maxRows: z.number().int().min(1).max(500), defaultRows: z.number().int().min(1).max(500),
  maxEvidenceMetrics: z.number().int().min(1).max(1000),
  artifact: z.object({ sharpeAbove: z.number().finite().min(0).max(1000), deflatedProbBelow: z.number().min(0).max(1),
    permutationPAbove: z.number().min(0).max(1) }).strict(),
}).strict().refine(value => value.defaultRows <= value.maxRows, 'default_rows_exceed_max')
export type ToolsConfiguration = z.infer<typeof toolsConfigSchema>

type Read = { resolver: RuntimeConfigResolver; requesterId: string; target?: string }
// Deadline for reading the configuration itself; it cannot come from that configuration.
// Every runtime-config consumer in this repository uses the same bootstrap deadline.
const CONFIG_READ_DEADLINE_MS = 5000

async function readEntry(read: Read, key: string): Promise<unknown | null> {
  const result = await read.resolver.config({ requester: bindDirectRequester(read.requesterId), key,
    ...(read.target ? { target: read.target } : {}), signal: AbortSignal.timeout(CONFIG_READ_DEADLINE_MS), deadlineRequired: true })
  return !result.found || result.stale || result.fallback ? null : result.value
}

/** Missing, stale, fallback or malformed configuration disables the indexer for this cycle. */
export async function readIndexerConfiguration(read: Read): Promise<IndexerConfiguration | null> {
  const parsed = indexerConfigSchema.safeParse(await readEntry(read, RESULTS_INDEXER_KEY))
  return parsed.success && parsed.data.enabled ? parsed.data : null
}

/** The tools appear only for an enabled entry that names the requesting peer (same binding as quant-research.v1). */
export async function readToolsConfiguration(resolver: RuntimeConfigResolver | null, peerId: string): Promise<ToolsConfiguration | null> {
  if (!resolver) return null
  const parsed = toolsConfigSchema.safeParse(await readEntry({ resolver, requesterId: peerId, target: peerId }, RESULTS_TOOLS_KEY))
  return parsed.success && parsed.data.enabled && parsed.data.readers.includes(peerId) ? parsed.data : null
}
