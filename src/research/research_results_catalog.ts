import { dirname, join } from 'node:path'
import { bytesHash } from './quant_research_contract.ts'
import { compactToIso, label, metric, type MetricRow, type OosKind, type ResearchSystem, type ResultRow, type SourceObservation } from './research_results_contract.ts'
import { readBounded } from './research_results_files.ts'

/**
 * The updown-mm strategy catalog (`strategy-catalog/1`) holds audited snapshot evidence of Auto-Researcher and BTF runs.
 * Its sources are snapshot deliveries, so the index reads it as one more read-only, dated source.
 */
export type CatalogConfig = { enabled: boolean; pointerPath: string; maxBytes: number; sources: string[]; roles: string[]; maxRecords: number }

export const CATALOG_SCHEMA = 'strategy-catalog/1'
const POINTER_SCHEMA = 'strategy-catalog-pointer/1'
// Format bound, not a tunable: the pointer is a fixed three-field document ({bytes, schema, sha256}, about 133 bytes).
const POINTER_MAX_BYTES = 4096
/** Catalog source name -> index system and the evaluation scope its `oos: true` flag denotes. */
export const CATALOG_SOURCES: Record<string, { system: ResearchSystem; oos: OosKind }> = {
  autoresearch: { system: 'auto', oos: 'cv_test_fold' },
  btf: { system: 'system-b', oos: 'walk_forward_oos' },
  altcoin: { system: 'system-a', oos: 'walk_forward_oos' },
}
type CatalogRecord = Record<string, any>
type Pooled = { rate: number; trades: number; folds: number }

export function catalogSourceId(source: string): string { return 'catalog-' + source }

function unitValue(value: unknown): { unit: string; value: number } | null {
  const v = value as { unit?: unknown; value?: unknown } | null
  return v && typeof v.unit === 'string' && /^[a-z_]{1,32}$/.test(v.unit) && typeof v.value === 'number' && Number.isFinite(v.value)
    ? { unit: v.unit, value: v.value } : null
}

function trades(record: CatalogRecord): number | null {
  return Number.isSafeInteger(record.trade_count) && record.trade_count >= 0 ? record.trade_count as number : null
}

/** Pooled trade win rate of each Auto run from its catalog fold records: winning trades over all trades. */
export function pooledByRun(records: CatalogRecord[]): Map<string, Pooled> {
  const sums = new Map<string, { wins: number; trades: number; folds: number }>()
  for (const r of records) {
    const n = trades(r)
    if (r.source !== 'autoresearch' || r.scope !== 'fold' || typeof r.run_id !== 'string' || typeof r.trade_win_rate_pct !== 'number' || n === null) continue
    const s = sums.get(r.run_id) ?? { wins: 0, trades: 0, folds: 0 }
    s.wins += r.trade_win_rate_pct / 100 * n; s.trades += n; s.folds++
    sums.set(r.run_id, s)
  }
  return new Map([...sums].filter(([, s]) => s.trades > 0).map(([id, s]) => [id, { rate: s.wins / s.trades, trades: s.trades, folds: s.folds }]))
}

/**
 * The win-rate metrics of one record. Only a fold record is one exact trade sample, indexed as `win_rate`.
 * An Auto experiment record stores the unweighted fold mean: it becomes `win_rate_fold_mean`, and `win_rate`
 * is the pooled rate of the run's fold records. Any other scope keeps the value as `win_rate_reported`.
 */
export function winRateMetrics(record: CatalogRecord, oos: OosKind, pooled: Pooled | undefined): (MetricRow | null)[] {
  const reported = typeof record.trade_win_rate_pct === 'number' ? record.trade_win_rate_pct / 100 : null
  if (record.scope === 'fold') return [reported === null ? null : metric('win_rate', reported, oos, trades(record), 'catalog_trade_win_rate')]
  if (record.source === 'autoresearch' && record.scope === 'experiment') {
    // n of the fold mean = the run's fold records; the record's own fold count is used only when it is positive.
    const own = record.fold_consistency?.reported_fold_observations
    const folds = pooled?.folds ?? (Number.isSafeInteger(own) && own > 0 ? own : null)
    return [pooled ? metric('win_rate', pooled.rate, 'cv_test_fold', pooled.trades, 'trade_win_rate_pooled') : null,
      reported === null ? null : metric('win_rate_fold_mean', reported, 'cv_test_fold', folds, 'trade_win_rate_fold_mean')]
  }
  return [reported === null ? null : metric('win_rate_reported', reported, oos, trades(record), 'catalog_trade_win_rate')]
}

export function catalogMetrics(record: CatalogRecord, oos: OosKind, pooled?: Pooled): MetricRow[] {
  const n = trades(record)
  const ret = unitValue(record.net_return), drawdown = unitValue(record.drawdown)
  const rows: (MetricRow | null)[] = [...winRateMetrics(record, oos, pooled),
    metric('sharpe', record.sharpe, oos, n), metric('trade_count', n, oos, n),
    ret ? metric('net_return_' + ret.unit, ret.value, oos, n) : null,
    drawdown ? metric('drawdown_' + drawdown.unit, drawdown.value, oos, n) : null,
  ]
  return rows.filter((row): row is MetricRow => row !== null)
}

const ULID_ALPHABET = '0123456789abcdefghjkmnpqrstvwxyz'
/**
 * The run time encoded in a run ID: `exp_YYYYMMDD_HHMMSS_*` (Auto), a `YYYYMMDDTHHMMSSZ` stamp, or a ULID suffix
 * (`bt_01kw...`, 48-bit millisecond prefix). Anything else is unknown; the data window is never a run time.
 */
export function runTime(runId: unknown): string | null {
  if (typeof runId !== 'string') return null
  const exp = /^exp_(\d{8})_(\d{6})_/.exec(runId)
  if (exp) return compactToIso(`${exp[1]}T${exp[2]}Z`)
  const stamp = /(\d{8}T\d{6}Z)/.exec(runId)
  if (stamp) return compactToIso(stamp[1]!)
  const ulid = /_([0-9a-hjkmnp-tv-z]{26})$/i.exec(runId)
  if (!ulid) return null
  let ms = 0
  for (const c of ulid[1]!.slice(0, 10).toLowerCase()) ms = ms * 32 + ULID_ALPHABET.indexOf(c)
  const date = new Date(ms)
  return Number.isFinite(date.getTime()) && ms > 0 ? date.toISOString() : null
}

function datasetRef(record: CatalogRecord): string | null {
  const window = record.date_start || record.date_end ? ` window=${label(record.date_start) ?? '?'}..${label(record.date_end) ?? '?'}` : ''
  return label(`config=${record.config_id ?? 'unknown'}${window}`, 256)
}

export function catalogRow(record: CatalogRecord, evidence: { path: string; sha256: string }, pooled?: Map<string, Pooled>): ResultRow | null {
  const source = CATALOG_SOURCES[record.source]
  const id = typeof record.id === 'string' && /^[a-f0-9]{64}$/.test(record.id) ? record.id : null
  const scope = typeof record.scope === 'string' && /^[a-z_]{1,24}$/.test(record.scope) ? record.scope : null
  if (!source || !id || !scope) return null
  return {
    resultId: `${source.system}:catalog-${scope}:${id}`, system: source.system, sourceId: catalogSourceId(record.source),
    kind: 'catalog_' + scope, nativeId: label(record.run_id) ?? id, family: label(record.name), title: label(record.comparison_group, 256),
    venue: label(record.venue), universe: label(record.symbol), timeframe: label(record.timeframe), status: label(record.availability),
    verdict: label(record.validation), gatePassed: null, gateJson: label(record.metric_contract, 256),
    createdAt: runTime(record.run_id), finishedAt: null, codeRevision: null, datasetRef: datasetRef(record),
    costBasis: label(record.cost_basis), evidencePath: `${evidence.path}#${id}`, evidenceSha256: evidence.sha256,
    metrics: catalogMetrics(record, record.oos === true ? source.oos : 'unknown', pooled?.get(record.run_id)),
  }
}

/** Read the pointer, verify the model bytes against its SHA-256, then map the configured sources and roles. */
export function readCatalogModel(pointerPath: string, maxBytes: number): { model: any; path: string; sha256: string } {
  const pointer = JSON.parse(readBounded(pointerPath, POINTER_MAX_BYTES).toString('utf8'))
  if (pointer?.schema !== POINTER_SCHEMA || typeof pointer.sha256 !== 'string' || !/^[a-f0-9]{64}$/.test(pointer.sha256)) throw new Error('catalog_pointer_invalid')
  const path = join(dirname(pointerPath), 'versions', pointer.sha256 + '.json')
  const bytes = readBounded(path, maxBytes)
  if (bytesHash(bytes) !== pointer.sha256) throw new Error('catalog_model_hash')
  const model = JSON.parse(bytes.toString('utf8'))
  if (model?.schema !== CATALOG_SCHEMA || !Array.isArray(model.records)) throw new Error('catalog_model_schema')
  return { model, path, sha256: pointer.sha256 }
}

/** `maxRecords` applies per catalog source, so one large source cannot starve another. */
export function collectCatalog(config: CatalogConfig): { rows: ResultRow[]; sources: SourceObservation[] } {
  const { model, path, sha256 } = readCatalogModel(config.pointerPath, config.maxBytes)
  const records = model.records as CatalogRecord[]
  const pooled = pooledByRun(records)
  const captured = new Map<string, string>((model.sources ?? []).map((s: any) => [s?.id, typeof s?.captured_at === 'string' ? s.captured_at : null]))
  const rows: ResultRow[] = [], sources: SourceObservation[] = []
  for (const name of config.sources.filter(s => CATALOG_SOURCES[s])) {
    const selected = records.filter(r => r?.source === name && config.roles.includes(r?.role))
    const mapped = selected.slice(0, config.maxRecords).map(r => catalogRow(r, { path, sha256 }, pooled)).filter((r): r is ResultRow => r !== null)
    rows.push(...mapped)
    sources.push({ sourceId: catalogSourceId(name), system: CATALOG_SOURCES[name]!.system, location: path,
      access: `strategy catalog snapshot, generated ${label(model.generated_at) ?? 'unknown'}`, records: mapped.length,
      skipped: selected.length - mapped.length, readError: selected.length > config.maxRecords ? 'record_budget_reached' : null,
      watermark: captured.get(name) ?? null, inputSha256: sha256 })
  }
  return { rows, sources }
}
