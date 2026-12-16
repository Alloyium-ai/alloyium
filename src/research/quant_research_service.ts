import { readFileSync } from 'node:fs'
import { z } from 'zod'
import { bindDirectRequester } from '../runtime/runtime_config_plane.ts'
import { openResearchBridgeProjection } from './quant_research_bridge_projection.ts'
import { liveConfigLockPaths, openLiveConfig } from '../runtime/live_config_bootstrap.ts'
import { recoverEndedIncarnationLocks } from '../runtime/runtime_config_consumer.ts'
import { digest, validateSnapshot, type ResearchSnapshot } from './quant_research_contract.ts'
import { assertPublicationPath, buildResearchSnapshot, materializeResearchSources, publishSnapshot, publisherConfigSchema, type PublisherConfig } from './quant_research_publisher.ts'
import { ResearchSnapshotReader } from './quant_research_reader.ts'
export const RESEARCH_SERVICE_KEY = 'quant-research.publisher-service.v1'
export const researchServiceSchema = z.object({
  schema: z.literal('alloyium.quant-research.publisher-service.v1'), enabled: z.boolean(),
  document: z.string().startsWith('/'), bind: z.string().min(1).max(256), port: z.number().int().min(1).max(65535),
  refreshMs: z.number().int().min(1000).max(3600000), publisher: publisherConfigSchema,
}).strict().refine(value => value.refreshMs < value.publisher.freshSeconds * 1000, 'refresh_must_precede_expiry')
export type ResearchServiceConfig = z.infer<typeof researchServiceSchema>
type Options = { readConfig: () => Promise<ResearchServiceConfig | null>; reader: ResearchSnapshotReader;
  materialize?: (config: PublisherConfig, now: Date) => Promise<void>; now?: () => Date }

/** Reuse the read plane's refresh lifecycle. HTTP requests remain cache-only. */
export class ResearchPublication {
  private busy = false
  private stopped = false
  constructor(private readonly options: Options) {}
  stop(): void { this.stopped = true }
  async refresh(): Promise<{ published: boolean; reason?: string }> {
    if (this.busy || this.stopped) return { published: false, reason: 'refresh_inactive' }
    this.busy = true
    try {
      const raw = await this.options.readConfig()
      if (!raw) return { published: false, reason: 'publisher_not_enrolled' }
      const config = researchServiceSchema.parse(raw)
      if (!config.enabled) return { published: false, reason: 'publisher_disabled' }
      const now = this.options.now?.() ?? new Date()
      assertPublicationPath(config.publisher, config.document)
      await (this.options.materialize ?? materializeResearchSources)(config.publisher, now)
      if (this.stopped || digest(await this.options.readConfig()) !== digest(config)) return { published: false, reason: 'publisher_configuration_changed' }
      let previous: ResearchSnapshot | undefined
      try { previous = validateSnapshot(readFileSync(config.document, 'utf8'), config.publisher.maxSnapshotBytes) } catch {}
      const snapshot = buildResearchSnapshot(config.publisher, now, previous)
      publishSnapshot(config.document, snapshot)
      this.options.reader.loadDocument(config.document)
      return { published: true }
    } catch { return { published: false, reason: 'publisher_refresh_failed' } }
    finally { this.busy = false }
  }
}

/**
 * Remove runtime-config locks and lock candidates that the previous incarnation of this
 * container left when it exited mid-read. The lock paths come from the bootstrap file.
 */
export async function recoverResearchReaderLocks(
  bootstrap: string,
  recover: typeof recoverEndedIncarnationLocks = recoverEndedIncarnationLocks,
  report: (line: string) => void = (line) => console.error(line),
): Promise<number> {
  const recovered = await recover(liveConfigLockPaths(bootstrap))
  for (const entry of recovered) report(JSON.stringify({ event: 'runtime_config_lock_recovered', ...entry }))
  return recovered.length
}

export async function startManagedResearchReader(
  bootstrap: string,
  recoverLocks: (bootstrap: string) => Promise<unknown> = (path) => recoverResearchReaderLocks(path),
): Promise<{ stop(): void }> {
  // Boot recovery runs first, before the consumer takes any lock.
  await recoverLocks(bootstrap)
  const consumer = openLiveConfig(bootstrap, { requireLiveSourceObservation: true })
  const bridge = process.env.A2A_RESEARCH_BRIDGE_BOOTSTRAP_FILE
    ? await openResearchBridgeProjection(process.env.A2A_RESEARCH_BRIDGE_BOOTSTRAP_FILE, consumer.resolver, consumer.requesterId) : undefined
  const readConfig = async (): Promise<ResearchServiceConfig | null> => {
    const result = await consumer.resolver.config({ requester: bindDirectRequester(consumer.requesterId), key: RESEARCH_SERVICE_KEY,
      signal: AbortSignal.timeout(5000), deadlineRequired: true })
    if (!result.found || result.stale || result.fallback) return null
    const parsed = researchServiceSchema.safeParse(result.value)
    return parsed.success && parsed.data.enabled ? parsed.data : null
  }
  const initial = await readConfig()
  if (!initial) { consumer.close(); throw new Error('research_publisher_not_enrolled') }
  const reader = new ResearchSnapshotReader(initial.publisher.maxSnapshotBytes)
  reader.loadDocument(initial.document)
  const binding = (config: ResearchServiceConfig) => digest({ document: config.document, bind: config.bind, port: config.port, maxBytes: config.publisher.maxSnapshotBytes })
  const publication = new ResearchPublication({ reader, readConfig: async () => {
    const config = await readConfig()
    return config && binding(config) === binding(initial) ? config : null
  } })
  const server = Bun.serve({ hostname: initial.bind, port: initial.port, fetch: request => reader.fetch(request) })
  let timer: ReturnType<typeof setTimeout> | undefined, stopped = false
  const refresh = async () => {
    await publication.refresh()
    if (!stopped) {
      const config = await readConfig().catch(() => null)
      timer = setTimeout(() => { void refresh() }, config?.refreshMs ?? initial.refreshMs)
    }
  }
  const stopBridge = bridge?.start()
  void refresh()
  return { stop() { stopped = true; stopBridge?.(); publication.stop(); if (timer) clearTimeout(timer); server.stop(); consumer.close() } }
}
