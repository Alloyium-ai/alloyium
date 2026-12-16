import { MongoClient } from 'mongodb'
import { digest } from './quant_research_contract.ts'
import { readMongoCredential, readOnlyMongoOptions } from './quant_research_mongo.ts'
import { isoTime, label, metric, type MetricRow, type ResultRow, type SourceObservation } from './research_results_contract.ts'

export type AutoConfig = { enabled: boolean; uriFile: string; database: string; maxRows: number; timeoutMs: number }
type Collection = { find: (query: unknown, options: unknown) => { toArray(): Promise<any[]> } }
export type MongoPort = { connect(): Promise<unknown>; db(name: string): { collection(name: string): Collection }; close(): Promise<unknown> }

export const AUTO_SOURCE = 'auto-experiments'
// The Auto-Researcher collection name is part of its storage contract.
const COLLECTION = 'experiments'
const PROJECTION = { _id: 0, experiment_id: 1, parent_id: 1, generation: 1, status: 1, created_at: 1, completed_at: 1,
  objective_value: 1, 'per_symbol.symbol': 1, 'per_symbol.timeframe': 1, 'per_symbol.fold_metrics.trading.win_rate': 1,
  'per_symbol.fold_metrics.trading.trade_count': 1, aggregate: 1, 'config.model_type': 1, 'config.fee_pct': 1,
  'config.timeframes': 1, 'config.symbols': 1, 'config.target_horizon': 1 }
const AGGREGATE_FIELDS = ['mean_accuracy', 'mean_roc_auc', 'mean_f1', 'cv_std_accuracy']
const TRADING_FIELDS = ['sharpe_ratio', 'sortino_ratio', 'profit_factor', 'max_drawdown_pct', 'total_return_pct',
  'expected_value_per_trade', 'avg_win_loss_ratio', 'trades_per_day', 'time_in_market_pct']

/** Exact pooled trade win rate: winning trades over all trades across every CV test fold. */
export function pooledTradeWinRate(perSymbol: unknown): { rate: number | null; trades: number; folds: number } {
  let wins = 0, trades = 0, folds = 0
  for (const run of Array.isArray(perSymbol) ? perSymbol : []) {
    for (const fold of Array.isArray(run?.fold_metrics) ? run.fold_metrics : []) {
      const rate = fold?.trading?.win_rate, count = fold?.trading?.trade_count
      if (typeof rate !== 'number' || !Number.isFinite(rate) || !Number.isSafeInteger(count) || count < 0) continue
      folds++; trades += count; wins += rate * count
    }
  }
  return { rate: trades > 0 ? wins / trades : null, trades, folds }
}

function experimentMetrics(doc: Record<string, any>): MetricRow[] {
  const pooled = pooledTradeWinRate(doc.per_symbol)
  const trading = doc.aggregate?.trading ?? {}
  const rows: (MetricRow | null)[] = [
    pooled.rate === null ? null : metric('win_rate', pooled.rate, 'cv_test_fold', pooled.trades, 'trade_win_rate_pooled'),
    metric('win_rate_fold_mean', trading.win_rate, 'cv_test_fold', pooled.folds, 'trade_win_rate_fold_mean'),
    metric('trade_count', pooled.trades, 'cv_test_fold', pooled.trades),
    metric('objective_value', doc.objective_value, 'cv_test_fold'),
    ...AGGREGATE_FIELDS.map(name => metric(name, doc.aggregate?.[name], 'cv_test_fold', pooled.folds)),
    ...TRADING_FIELDS.map(name => metric(name, trading[name], 'cv_test_fold', pooled.folds)),
  ]
  return rows.filter((row): row is MetricRow => row !== null)
}

function joined(value: unknown): string | null {
  return Array.isArray(value) ? label(value.filter(item => typeof item === 'string').join(','), 256) : null
}

export function autoExperimentRow(doc: Record<string, any>, database: string): ResultRow | null {
  const id = label(doc.experiment_id)
  if (!id) return null
  const fee = typeof doc.config?.fee_pct === 'number' ? doc.config.fee_pct : null
  return {
    resultId: 'auto:experiment:' + id, system: 'auto', sourceId: AUTO_SOURCE, kind: 'experiment', nativeId: id,
    family: label(doc.config?.model_type), title: label(doc.parent_id ? `generation ${doc.generation} child of ${doc.parent_id}` : `generation ${doc.generation}`),
    venue: null, universe: joined(doc.config?.symbols), timeframe: joined(doc.config?.timeframes), status: label(doc.status), verdict: null,
    gatePassed: null, gateJson: null, createdAt: isoTime(doc.created_at), finishedAt: isoTime(doc.completed_at), codeRevision: null,
    datasetRef: null, costBasis: fee === null ? 'unknown fee' : `net of round-trip fee_pct=${fee}`,
    evidencePath: `mongo:${database}/${COLLECTION}/${id}`, evidenceSha256: digest(JSON.parse(JSON.stringify(doc))), metrics: experimentMetrics(doc),
  }
}

/** One bounded read through the scoped read-only user. The credential never leaves this function. */
export async function collectAuto(config: AutoConfig,
  createClient: (uri: string, options: unknown) => MongoPort = (uri, options) => new MongoClient(uri, options as any) as unknown as MongoPort,
): Promise<{ rows: ResultRow[]; source: SourceObservation }> {
  const source: SourceObservation = { sourceId: AUTO_SOURCE, system: 'auto', location: `mongo:${config.database}/${COLLECTION}`,
    access: 'mongodb read-only user, bounded find', records: 0, skipped: 0, readError: null, watermark: null, inputSha256: null }
  let client: MongoPort | undefined
  try {
    client = createClient(readMongoCredential(config.uriFile), readOnlyMongoOptions(config.timeoutMs))
    await client.connect()
    const docs = await client.db(config.database).collection(COLLECTION).find({},
      { projection: PROJECTION, sort: { created_at: -1 }, limit: config.maxRows, maxTimeMS: config.timeoutMs }).toArray()
    const rows = docs.map(doc => autoExperimentRow(doc, config.database)).filter((row): row is ResultRow => row !== null)
    const watermark = rows.map(row => row.createdAt).filter(Boolean).sort().at(-1) ?? null
    return { rows, source: { ...source, records: rows.length, skipped: docs.length - rows.length, watermark,
      readError: docs.length >= config.maxRows ? 'row_budget_reached' : null } }
  } catch {
    // Driver errors can carry the connection string. Report a fixed class only.
    return { rows: [], source: { ...source, readError: 'database_unavailable' } }
  } finally { await client?.close().catch(() => {}) }
}
