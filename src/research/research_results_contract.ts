import { safeText } from './quant_research_contract.ts'

// Protocol identity of the index file. Readers refuse any other value.
export const RESULTS_INDEX_SCHEMA = 'alloyium.research-results.index.v1'

export const SYSTEMS = ['system-a', 'system-b', 'auto'] as const
export type ResearchSystem = typeof SYSTEMS[number]

/** Evaluation scope of one metric. Only the first three are out-of-sample. */
export const OOS_KINDS = ['walk_forward_oos', 'cv_test_fold', 'sealed_holdout', 'in_sample', 'unknown'] as const
export type OosKind = typeof OOS_KINDS[number]
export const OUT_OF_SAMPLE: readonly OosKind[] = ['walk_forward_oos', 'cv_test_fold', 'sealed_holdout']

/** Exact computation behind each derived metric. The tools return these texts with every answer. */
export const DEFINITIONS = {
  daily_hit_rate: 'System A: count(r > 0) / count(r) over report.oos_daily_returns (walk-forward OOS daily portfolio, ' +
    'net of the modelled friction, fee 0). n = OOS days. Same as altcoin_researcher_ui/metrics.py hit_rate.',
  trade_win_rate_pooled: 'Auto: sum(win_rate_f * trade_count_f) / sum(trade_count_f) over every CV test fold of the experiment ' +
    '(Mongo per_symbol[].fold_metrics[].trading, or the catalog fold records of the run); net of config.fee_pct. n = trades.',
  trade_win_rate_fold_mean: 'Auto: aggregate.trading.win_rate as stored; unweighted mean of fold win rates, a fold with 0 trades counts 0. n = folds.',
  catalog_trade_win_rate: 'Strategy catalog (updown-mm strategy-catalog/1): trade_win_rate_pct / 100 as reported. A fold record is ' +
    'indexed as win_rate (one CV test fold, n = its trades). Other scopes are win_rate_reported; an Auto experiment record ' +
    'is win_rate_fold_mean, and its win_rate is the pooled rate of its fold records.',
  source_value: 'Value copied from the source record without change.',
} as const
export type DefinitionId = keyof typeof DEFINITIONS

export type MetricRow = {
  name: string; value: number; n: number | null; oosKind: OosKind; definition: DefinitionId
}
export type ResultRow = {
  resultId: string; system: ResearchSystem; sourceId: string; kind: string; nativeId: string
  family: string | null; title: string | null; venue: string | null; universe: string | null; timeframe: string | null
  status: string | null; verdict: string | null; gatePassed: number | null; gateJson: string | null
  createdAt: string | null; finishedAt: string | null; codeRevision: string | null; datasetRef: string | null
  costBasis: string | null; evidencePath: string | null; evidenceSha256: string | null
  metrics: MetricRow[]
}
export type SourceObservation = {
  sourceId: string; system: ResearchSystem; location: string; access: string
  records: number; skipped: number; readError: string | null; watermark: string | null; inputSha256: string | null
}

/** Keep identifiers and short labels to a closed character set. */
export function label(value: unknown, cap = 128): string | null {
  if (typeof value !== 'string' && typeof value !== 'number') return null
  const text = safeText(String(value), cap).trim()
  return text.length ? text : null
}

/** Accept only finite numbers; the index never stores NaN or infinity. */
export function finite(value: unknown): number | null {
  return typeof value === 'number' && Number.isFinite(value) ? value : null
}

export function metric(name: string, value: unknown, oosKind: OosKind, n: number | null = null,
  definition: DefinitionId = 'source_value'): MetricRow | null {
  const number = finite(value)
  return number === null ? null : { name, value: number, n, oosKind, definition }
}

/** Collect numeric fields of one source object under a fixed prefix. */
export function numericMetrics(value: unknown, prefix: string, oosKind: OosKind, cap: number): MetricRow[] {
  if (!value || typeof value !== 'object' || Array.isArray(value)) return []
  const rows: MetricRow[] = []
  for (const [key, item] of Object.entries(value as Record<string, unknown>)) {
    if (rows.length >= cap || !/^[A-Za-z0-9_]{1,64}$/.test(key)) continue
    const row = metric(prefix + key, item, oosKind)
    if (row) rows.push(row)
  }
  return rows
}

/** `20261031T020006Z` (file-name stamp) to ISO-8601. */
export function compactToIso(stamp: string): string | null {
  const m = /^(\d{4})(\d{2})(\d{2})T(\d{2})(\d{2})(\d{2})Z$/.exec(stamp)
  return m ? `${m[1]}-${m[2]}-${m[3]}T${m[4]}:${m[5]}:${m[6]}.000Z` : null
}

export function isoTime(value: unknown): string | null {
  if (value instanceof Date) return Number.isFinite(value.getTime()) ? value.toISOString() : null
  if (typeof value !== 'string') return null
  const ms = Date.parse(value)
  return Number.isFinite(ms) ? new Date(ms).toISOString() : null
}
