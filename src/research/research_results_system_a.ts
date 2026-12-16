import { join } from 'node:path'
import { compactToIso, label, metric, numericMetrics, isoTime, type MetricRow, type ResultRow, type SourceObservation } from './research_results_contract.ts'
import { listNames, openReadOnly, readJson } from './research_results_files.ts'

export type SystemAConfig = {
  enabled: boolean; backupDir: string; trialsDir: string; reportsDir: string
  maxTrials: number; maxReports: number; maxReportBytes: number; maxMetrics: number
}
type Trial = Record<string, unknown> & { trial_id: string; created_at: string }
type ReleaseWindow = { start: number; end: number; release: string }

export const SYSTEM_A_SOURCE = 'system-a-ledger'
const BACKUP_NAME = /^ledger-\d{8}T\d{6}Z\.db$/
const NIGHT_NAME = /^\d{4}-\d{2}-\d{2}$/
const CYCLE_NAME = /^cycle-\d{8}T\d{6}Z\.json$/
const TRIAL_ID = /^[a-f0-9]{32}$/
const TRIAL_COLUMNS = ['trial_id', 'round_id', 'config_sha', 'created_at', 'finished_at', 'family', 'venue', 'grain', 'title',
  'status', 'verdict', 'net_sharpe_ann', 'net_sharpe_ci_lower', 'gross_sharpe_ann', 'net_mean_daily_bps', 'deflated_prob_grid',
  'cumulative_trials_at_eval', 'deflated_prob_cumulative', 'permutation_p_value', 'pbo', 'breakeven_bps', 'null_clean',
  'holdout_checked_at', 'holdout_net_sharpe', 'holdout_ci_lower', 'holdout_perm_p', 'holdout_passed',
  'gross_mean_daily_bps', 'friction_mean_daily_bps', 'net_of_friction_mean_daily_bps', 'cost_basis', 'gate_results']
// Walk-forward research-block statistics in the ledger; the holdout columns are the sealed gate.
const OOS_COLUMNS = ['net_sharpe_ann', 'net_sharpe_ci_lower', 'gross_sharpe_ann', 'net_mean_daily_bps', 'deflated_prob_grid',
  'deflated_prob_cumulative', 'permutation_p_value', 'pbo', 'breakeven_bps', 'gross_mean_daily_bps', 'friction_mean_daily_bps',
  'net_of_friction_mean_daily_bps']
const HOLDOUT_COLUMNS = ['holdout_net_sharpe', 'holdout_ci_lower', 'holdout_perm_p']

/** UI-identical daily hit rate: strictly positive days over all OOS days. */
export function dailyHitRate(series: unknown): { rate: number; days: number; wins: number; zeroDays: number } | null {
  if (!Array.isArray(series) || series.length === 0) return null
  let wins = 0, zeroDays = 0
  for (const value of series) {
    if (typeof value !== 'number' || !Number.isFinite(value)) return null
    if (value > 0) wins++
    else if (value === 0) zeroDays++
  }
  return { rate: wins / series.length, days: series.length, wins, zeroDays }
}

export function readTrials(ledgerPath: string, maxTrials: number): { trials: Trial[]; total: number } {
  const db = openReadOnly(ledgerPath)
  try {
    const total = Number((db.query('SELECT count(*) AS n FROM trials').get() as { n: number }).n)
    const trials = db.query(`SELECT ${TRIAL_COLUMNS.join(', ')} FROM trials ORDER BY created_at DESC LIMIT ?`).all(maxTrials) as Trial[]
    return { trials, total }
  } finally { db.close() }
}

/** Map a trial creation time to the release that ran the nightly cycle around it. */
export function releaseWindows(reports: unknown[]): ReleaseWindow[] {
  const windows: ReleaseWindow[] = []
  for (const report of reports) {
    const r = report as Record<string, unknown>
    const start = Date.parse(String(r?.started_at ?? ''))
    const seconds = Number(r?.duration_seconds)
    if (!Number.isFinite(start) || !Number.isFinite(seconds) || seconds < 0 || typeof r.release !== 'string'
      || !/^[a-f0-9]{40}$/.test(r.release)) continue
    windows.push({ start, end: start + seconds * 1000, release: r.release })
  }
  return windows
}

export function releaseAt(windows: ReleaseWindow[], createdAt: string | null): string | null {
  const at = createdAt ? Date.parse(createdAt) : NaN
  return Number.isFinite(at) ? windows.find(w => at >= w.start && at <= w.end)?.release ?? null : null
}

export function readCycleReports(config: SystemAConfig): unknown[] {
  const reports: unknown[] = []
  for (const night of listNames(config.reportsDir, NIGHT_NAME, config.maxReports)) {
    for (const name of listNames(join(config.reportsDir, night), CYCLE_NAME, config.maxReports)) {
      try { reports.push(readJson(join(config.reportsDir, night, name), config.maxReportBytes).value) } catch {}
    }
  }
  return reports
}

/**
 * Report fields that are walk-forward OOS results (eval-ohlc-trends xsec `result` and double_ma `results.<mode>`).
 * Every other numeric field is a setting or a count (horizon, n_folds, trials, bars_per_year...) and is tagged `unknown`.
 */
export const REPORT_OOS_FIELDS = new Set(['mean_rank_ic', 'rank_ic_t', 'decile_spread_sharpe_ann', 'decile_spread_mean_daily_bps',
  'gross_mean_daily_bps', 'friction_mean_daily_bps', 'net_of_friction_mean_daily_bps', 'permutation_null_median_sharpe',
  'permutation_p_value', 'deflated_probability', 'deflated_expected_max_sharpe', 'gross_sharpe_ann', 'net_sharpe_ann',
  'net_mean_bar_ret', 'breakeven_friction_bps_per_side', 'pbo', 'per_symbol_mean_sharpe', 'avg_annual_turnover'])

function block(value: unknown, prefix: string, cap: number): MetricRow[] {
  return numericMetrics(value, prefix, 'unknown', cap)
    .map(row => REPORT_OOS_FIELDS.has(row.name.slice(prefix.length)) ? { ...row, oosKind: 'walk_forward_oos' as const } : row)
}

/** Statistics from the report body: xsec `result`, double_ma `results.<mode>`; `cap` per block. */
export function reportMetrics(report: Record<string, unknown> | null, cap: number): MetricRow[] {
  if (!report) return []
  const results = report.results as Record<string, unknown> | undefined
  return [...block(report.result, 'xsec_', cap), ...block(results?.pooled_global, 'pooled_', cap),
    ...block(results?.per_symbol_adaptive, 'adaptive_', cap)]
}

function trialMetrics(trial: Trial, report: Record<string, unknown> | null, cap: number): MetricRow[] {
  const hit = dailyHitRate(report?.oos_daily_returns)
  const rows: (MetricRow | null)[] = OOS_COLUMNS.map(name => metric(name, trial[name], 'walk_forward_oos'))
  rows.push(...HOLDOUT_COLUMNS.map(name => metric(name, trial[name], 'sealed_holdout')))
  rows.push(metric('cumulative_trials_at_eval', trial.cumulative_trials_at_eval, 'unknown'))
  if (hit) {
    rows.push(metric('win_rate', hit.rate, 'walk_forward_oos', hit.days, 'daily_hit_rate'))
    // Counts describe the OOS sample; they are not OOS results.
    rows.push(metric('oos_days', hit.days, 'unknown', hit.days))
    rows.push(metric('oos_zero_days', hit.zeroDays, 'unknown', hit.days))
  }
  const own = new Set(rows.filter(Boolean).map(row => row!.name))
  return [...rows.filter((row): row is MetricRow => row !== null), ...reportMetrics(report, cap).filter(row => !own.has(row.name))]
}

export function systemATrialRow(trial: Trial, report: Record<string, unknown> | null, evidence: { path: string; sha256: string } | null,
  release: string | null, maxMetrics: number): ResultRow {
  const cost = report?.cost_model as Record<string, unknown> | undefined
  const costBasis = [label(trial.cost_basis), cost ? `fee_bps_per_side=${cost.fee_bps_per_side} friction_bps_per_side=${cost.friction_bps_per_side}` : null]
    .filter(Boolean).join('; ') || null
  return {
    resultId: 'system-a:trial:' + trial.trial_id, system: 'system-a', sourceId: SYSTEM_A_SOURCE, kind: 'trial', nativeId: trial.trial_id,
    family: label(trial.family), title: label(trial.title, 256), venue: label(trial.venue), universe: label(report?.n_symbols ?? (report?.result as Record<string, unknown> | undefined)?.n_symbols ?? null),
    timeframe: label(trial.grain), status: label(trial.status), verdict: label(trial.verdict),
    gatePassed: trial.holdout_passed === 0 || trial.holdout_passed === 1 ? Number(trial.holdout_passed) : null,
    gateJson: label(trial.gate_results, 2048), createdAt: isoTime(trial.created_at), finishedAt: isoTime(trial.finished_at),
    codeRevision: release, datasetRef: label(report?.holdout_manifest_sha ?? null), costBasis,
    evidencePath: evidence?.path ?? null, evidenceSha256: evidence?.sha256 ?? null, metrics: trialMetrics(trial, report, maxMetrics),
  }
}

function trialReport(config: SystemAConfig, trialId: string): { report: Record<string, unknown> | null; evidence: { path: string; sha256: string } | null } {
  if (!TRIAL_ID.test(trialId)) return { report: null, evidence: null }
  const path = join(config.trialsDir, trialId + '.result.json')
  try {
    const { value, sha256 } = readJson(path, config.maxReportBytes)
    const report = (value as Record<string, unknown>)?.report
    return { report: report && typeof report === 'object' ? report as Record<string, unknown> : null, evidence: { path, sha256 } }
  } catch { return { report: null, evidence: null } }
}

/** Read the newest immutable ledger backup and the matching trial result files. */
export function collectSystemA(config: SystemAConfig): { rows: ResultRow[]; source: SourceObservation } {
  const backup = listNames(config.backupDir, BACKUP_NAME, 1)[0]
  const source: SourceObservation = { sourceId: SYSTEM_A_SOURCE, system: 'system-a', location: config.backupDir,
    access: 'sqlite immutable read-only backup + trial result files', records: 0, skipped: 0, readError: null, watermark: null, inputSha256: null }
  if (!backup) return { rows: [], source: { ...source, readError: 'ledger_backup_missing' } }
  const ledgerPath = join(config.backupDir, backup)
  const { trials, total } = readTrials(ledgerPath, config.maxTrials)
  const windows = releaseWindows(readCycleReports(config))
  const rows = trials.map(trial => {
    const { report, evidence } = trialReport(config, trial.trial_id)
    if (!report) source.skipped++
    return systemATrialRow(trial, report, evidence, releaseAt(windows, isoTime(trial.created_at)), config.maxMetrics)
  })
  const watermark = compactToIso(backup.slice('ledger-'.length, -'.db'.length))
  return { rows, source: { ...source, location: ledgerPath, records: rows.length, watermark,
    readError: total > trials.length ? 'trial_budget_reached' : null } }
}
