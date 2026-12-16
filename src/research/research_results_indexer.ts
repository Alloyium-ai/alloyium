import type { ResearchSystem, ResultRow, SourceObservation } from './research_results_contract.ts'
import { AUTO_SOURCE, collectAuto } from './research_results_auto.ts'
import { CATALOG_SOURCES, catalogSourceId, collectCatalog } from './research_results_catalog.ts'
import { previousRows, writeIndex, type Collected } from './research_results_index.ts'
import { INDEXER_MIN_INTERVAL_MS, readIndexerConfiguration, type IndexerConfiguration } from './research_results_runtime_config.ts'
import { collectSystemA, SYSTEM_A_SOURCE } from './research_results_system_a.ts'
import { collectModelRuns, collectResearchJobs, SYSTEM_B_JOBS_SOURCE, SYSTEM_B_RUNS_SOURCE } from './research_results_system_b.ts'

type Observed = { rows: ResultRow[]; source: SourceObservation }
/** One collector reads one input and reports one observation per index source it feeds. */
type Collector = { sources: { sourceId: string; system: ResearchSystem }[] | ((c: IndexerConfiguration) => { sourceId: string; system: ResearchSystem }[])
  enabled: (c: IndexerConfiguration) => boolean; collect: (c: IndexerConfiguration) => Promise<Observed[]> }
export type IndexerDeps = { readConfig: () => Promise<IndexerConfiguration | null>; collectors?: Collector[]; now?: () => Date }

export const COLLECTORS: Collector[] = [
  { sources: [{ sourceId: SYSTEM_A_SOURCE, system: 'system-a' }], enabled: c => c.systemA.enabled, collect: async c => [collectSystemA(c.systemA)] },
  { sources: [{ sourceId: SYSTEM_B_JOBS_SOURCE, system: 'system-b' }], enabled: c => c.systemB.enabled, collect: async c => [collectResearchJobs(c.systemB)] },
  { sources: [{ sourceId: SYSTEM_B_RUNS_SOURCE, system: 'system-b' }], enabled: c => c.systemB.enabled, collect: async c => [collectModelRuns(c.systemB)] },
  { sources: [{ sourceId: AUTO_SOURCE, system: 'auto' }], enabled: c => c.auto.enabled, collect: async c => [await collectAuto(c.auto)] },
  { sources: c => c.catalog.sources.map(s => ({ sourceId: catalogSourceId(s), system: CATALOG_SOURCES[s]!.system })), enabled: c => c.catalog.enabled,
    collect: async c => { const { rows, sources } = collectCatalog(c.catalog)
      return sources.map(source => ({ rows: rows.filter(row => row.sourceId === source.sourceId), source })) } },
]

function failed(source: { sourceId: string; system: ResearchSystem }): Observed {
  return { rows: [], source: { sourceId: source.sourceId, system: source.system, location: '', access: '', records: 0,
    skipped: 0, readError: 'source_unavailable', watermark: null, inputSha256: null } }
}

/**
 * A source that cannot be read now keeps its previous rows. `carriedFrom` names the last build that read it
 * (it does not advance through later failed cycles), and the source keeps its last watermark, location and input hash.
 */
export function carryForward(indexPath: string, current: { rows: ResultRow[]; source: SourceObservation }): Collected {
  if (current.rows.length || !current.source.readError) return current
  const previous = (() => { try { return previousRows(indexPath, current.source.sourceId) } catch { return null } })()
  if (!previous?.rows.length) return current
  const source: SourceObservation = { ...current.source, location: previous.location ?? current.source.location,
    access: previous.access ?? current.source.access, watermark: previous.watermark, inputSha256: previous.inputSha256 }
  return { rows: previous.rows, source, carriedFrom: previous.carriedFrom ?? previous.builtAt }
}

export async function collectAll(config: IndexerConfiguration, collectors: Collector[]): Promise<Collected[]> {
  const out: Collected[] = []
  for (const collector of collectors.filter(c => c.enabled(config))) {
    const sources = typeof collector.sources === 'function' ? collector.sources(config) : collector.sources
    const current = await collector.collect(config).catch(() => sources.map(failed))
    for (const observed of current) out.push(carryForward(config.indexPath, observed))
  }
  return out
}

/** One cycle re-reads the live configuration, so every tunable applies at the next cycle. */
export class ResultsIndexer {
  private busy = false
  constructor(private readonly deps: IndexerDeps) {}

  async cycle(): Promise<{ built: boolean; reason?: string; rows?: number }> {
    if (this.busy) return { built: false, reason: 'cycle_active' }
    this.busy = true
    try {
      const config = await this.deps.readConfig().catch(() => null)
      if (!config) return { built: false, reason: 'indexer_not_enrolled' }
      const collected = await collectAll(config, this.deps.collectors ?? COLLECTORS)
      writeIndex(config.indexPath, collected, (this.deps.now?.() ?? new Date()).toISOString())
      return { built: true, rows: collected.reduce((sum, item) => sum + item.rows.length, 0) }
    } catch { return { built: false, reason: 'indexer_cycle_failed' } }
    finally { this.busy = false }
  }
}

/**
 * The indexer also projects the peer's signed Pi bridge entry, as the quant publisher does for its peer.
 * `bridgeBootstrap` names a private file with the Redis address and a Vault credential reference.
 */
export async function startIndexer(bootstrap: string, bridgeBootstrap?: string): Promise<{ stop(): void }> {
  const { openLiveConfig } = await import('../runtime/live_config_bootstrap.ts')
  const consumer = openLiveConfig(bootstrap, { requireLiveSourceObservation: true })
  const { openResearchBridgeProjection } = await import('./quant_research_bridge_projection.ts')
  const bridge = bridgeBootstrap ? await openResearchBridgeProjection(bridgeBootstrap, consumer.resolver, consumer.requesterId) : undefined
  const stopBridge = bridge?.start()
  const readConfig = () => readIndexerConfiguration({ resolver: consumer.resolver, requesterId: consumer.requesterId })
  const indexer = new ResultsIndexer({ readConfig })
  let timer: ReturnType<typeof setTimeout> | undefined, stopped = false
  const loop = async () => {
    const outcome = await indexer.cycle()
    console.log(JSON.stringify({ event: 'research_results_index_cycle', ...outcome, at: new Date().toISOString() }))
    if (stopped) return
    // The next interval comes from the live entry; a disabled or missing entry waits the schema minimum.
    const config = await readConfig().catch(() => null)
    timer = setTimeout(() => { void loop() }, config?.intervalMs ?? INDEXER_MIN_INTERVAL_MS)
  }
  void loop()
  return { stop() { stopped = true; stopBridge?.(); if (timer) clearTimeout(timer); consumer.close() } }
}

if (import.meta.main) {
  const args = process.argv.slice(2)
  const bootstrap = args.includes('--bootstrap') ? args[args.indexOf('--bootstrap') + 1] : undefined
  if (!bootstrap) throw new Error('indexer_bootstrap_required')
  // Bootstrap pointers only: the same variable names the quant publisher's bridge bootstrap.
  const service = await startIndexer(bootstrap, process.env.A2A_RESEARCH_BRIDGE_BOOTSTRAP_FILE)
  process.once('SIGTERM', () => service.stop())
  process.once('SIGINT', () => service.stop())
}
