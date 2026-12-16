import { researchHttpOutput, researchHttpReader, type CockpitHttpConfig } from './quant_research_http.ts'
import { base, systemA } from './quant_research_adapters.ts'
import { enrichAltcoin } from './quant_research_evidence.ts'
import { timestamp } from './quant_research_contract.ts'

export const ALTCOIN_NIGHT_SCHEMA = 'alloyium.quant-research.altcoin-night.v1'
export type AltcoinHttpConfig = Omit<CockpitHttpConfig, 'maxJobs'> & { maxCycles: number }
/** Read only the existing UI night view. Neither result IDs nor result text select another URL. */
export async function exportAltcoinNight(config: AltcoinHttpConfig, night: string,
  output: { root: string; path: string; maxBytes: number }, now: Date, fetchImpl: typeof fetch = fetch): Promise<void> {
  if (!/^20\d{2}-\d{2}-\d{2}$/.test(night) || !Number.isFinite(Date.parse(night + 'T12:00:00Z')) || new Date(night + 'T12:00:00Z').toISOString().slice(0, 10) !== night) throw new Error('altcoin_night_invalid')
  const publish = researchHttpOutput(output), read = researchHttpReader(config, fetchImpl)
  let body: unknown
  try {
    const result = await read('/api/nights/' + night), value = result.value
    if (value.date !== night || !Array.isArray(value.cycles) || value.cycles.length > config.maxCycles
      || typeof value.status !== 'string' || value.status.length > 64) throw new Error('altcoin_night_contract')
    for (const cycle of value.cycles) {
      if (!cycle || typeof cycle.cycle_id !== 'string' || !/^[A-Za-z0-9_-]{1,96}$/.test(cycle.cycle_id)
        || cycle.night_date !== undefined && cycle.night_date !== night) throw new Error('altcoin_cycle_contract')
    }
    body = { schema: ALTCOIN_NIGHT_SCHEMA, generated_at: now.toISOString(), date: night, status: value.status,
      cycles: value.cycles, input: { uri: result.uri, sha256: result.sha256 },
      coverage: { rows: value.cycles.length, maxRows: config.maxCycles, limitReached: value.cycles.length === config.maxCycles } }
    publish(body)
  } catch { publish({ schema: ALTCOIN_NIGHT_SCHEMA, generated_at: now.toISOString(), date: night,
    read_error: 'altcoin_night_unavailable', cycles: [] }) }
}

/** Normalize every declared cycle. An absent night produces no invented executed cycle. */
export function altcoinNightRecords(data: any, evidence: Parameters<typeof base>[1], expectedNight: string) {
  if (data.read_error || data.schema !== ALTCOIN_NIGHT_SCHEMA || data.date !== expectedNight
    || !Array.isArray(data.cycles) || data.cycles.length > 32) throw new Error('altcoin_night_rejected')
  const seen = new Set<string>()
  const records = data.cycles.map((cycle: any) => {
    if (!cycle || typeof cycle.cycle_id !== 'string' || !/^[A-Za-z0-9_-]{1,96}$/.test(cycle.cycle_id)
      || cycle.night_date !== undefined && cycle.night_date !== data.date) throw new Error('altcoin_cycle_rejected')
    const row = enrichAltcoin(systemA({ ...cycle, night_date: data.date }, evidence), cycle)
    if (seen.has(cycle.cycle_id)) {
      row.execution = { state: 'duplicate_native_cycle', reason: 'Duplicate cycle identity retained; no additional execution is proved', asOf: row.finishedAt }
      row.newTrials = null; row.launchedJobs = null
      for (const candidate of row.candidates) candidate.evidence?.reasons.push('Duplicate native cycle identity retained')
    }
    seen.add(cycle.cycle_id)
    if (typeof data.input?.uri === 'string' && /^https?:\/\//.test(data.input.uri) && /^[a-f0-9]{64}$/.test(data.input.sha256)) {
      const uri = new URL(data.input.uri)
      if (uri.username || uri.password || uri.search || uri.hash) throw new Error('altcoin_artifact_reference')
      row.artifacts.push({ path: data.input.uri.slice(0, 1024), sha256: data.input.sha256 })
    }
    return row
  })
  const times = records.map((row: any) => row.finishedAt ?? row.startedAt).filter(Boolean).sort()
  return { records, watermark: times.at(-1) ?? timestamp(data.generated_at),
    missing: data.status === 'missing' && records.length === 0,
    failedWithoutCycle: data.status === 'failed' && records.length === 0 }
}
