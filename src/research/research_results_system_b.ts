import { join } from 'node:path'
import { bytesHash } from './quant_research_contract.ts'
import { isoTime, label, metric, numericMetrics, type MetricRow, type ResultRow, type SourceObservation } from './research_results_contract.ts'
import { listNames, readBounded, readJson } from './research_results_files.ts'

export type SystemBConfig = { enabled: boolean; stateDir: string; maxJobs: number; maxModelRuns: number; maxFileBytes: number; maxMetrics: number }

export const SYSTEM_B_JOBS_SOURCE = 'system-b-research-jobs'
export const SYSTEM_B_RUNS_SOURCE = 'system-b-model-runs'
const JOB_NAME = /^a2a_[a-f0-9]{24}$/

/** Parse tab-separated text with RFC 4180 quoting (Python csv dialect with a tab delimiter). */
export function parseTsv(text: string): string[][] {
  const rows: string[][] = []
  let row: string[] = [], field = '', quoted = false
  for (let i = 0; i < text.length; i++) {
    const c = text[i]
    if (quoted) {
      if (c === '"' && text[i + 1] === '"') { field += '"'; i++ }
      else if (c === '"') quoted = false
      else field += c
    } else if (c === '"' && field === '') quoted = true
    else if (c === '\t') { row.push(field); field = '' }
    else if (c === '\n' || c === '\r') {
      if (c === '\r' && text[i + 1] === '\n') i++
      row.push(field); rows.push(row); row = []; field = ''
    } else field += c
  }
  if (field !== '' || row.length) { row.push(field); rows.push(row) }
  return rows
}

export function tsvRecords(text: string): Record<string, string>[] {
  const [header, ...rows] = parseTsv(text)
  if (!header) return []
  return rows.filter(row => row.length === header.length).map(row => Object.fromEntries(header.map((key, i) => [key, row[i]])))
}

function parsedMetrics(raw: string | undefined): unknown {
  try { return raw ? JSON.parse(raw) : null } catch { return null }
}

export function modelRunRow(record: Record<string, string>, evidence: { path: string; sha256: string }, maxMetrics: number): ResultRow | null {
  const runId = label(record.run_id)
  if (!runId) return null
  return {
    resultId: 'system-b:model-run:' + runId, system: 'system-b', sourceId: SYSTEM_B_RUNS_SOURCE, kind: 'model_run', nativeId: runId,
    family: label(record.model_id), title: label(record.note, 256), venue: null, universe: null, timeframe: null,
    status: label(record.status), verdict: label(record.status), gatePassed: null, gateJson: null,
    createdAt: isoTime(record.created_utc), finishedAt: null, codeRevision: label(record.git_commit), datasetRef: label(record.dataset_snapshot),
    costBasis: null, evidencePath: evidence.path, evidenceSha256: evidence.sha256,
    metrics: numericMetrics(parsedMetrics(record.metrics_json), '', 'unknown', maxMetrics),
  }
}

/** One research job is one hypothesis; its metrics come from the best trial and the trial counts. */
export function researchJobRow(result: Record<string, unknown>, receipt: Record<string, unknown>,
  evidence: { path: string; sha256: string }, maxMetrics: number): ResultRow | null {
  const runId = label(result.run_id)
  if (!runId) return null
  const trials = Array.isArray(result.trials) ? result.trials as Record<string, unknown>[] : []
  const best = trials.find(trial => trial?.trial_index === result.best_trial_index)
  const rows: (MetricRow | null)[] = [metric('n_trials', trials.length, 'unknown', trials.length),
    metric('passed_trials', trials.filter(trial => trial?.passed === true).length, 'unknown', trials.length),
    ...numericMetrics(best?.summary, 'best_', 'unknown', maxMetrics)]
  const dataset = result.dataset as Record<string, unknown> | undefined
  return {
    resultId: 'system-b:research-job:' + runId, system: 'system-b', sourceId: SYSTEM_B_JOBS_SOURCE, kind: 'research_job', nativeId: runId,
    family: label(receipt.model_id), title: label(result.search_space), venue: null, universe: label(dataset?.symbols ?? null), timeframe: null,
    status: label(receipt.status), verdict: label(result.resolution), gatePassed: null, gateJson: null,
    createdAt: isoTime(receipt.started_utc), finishedAt: isoTime(receipt.finished_utc), codeRevision: label(result.code_commit),
    datasetRef: label(dataset?.sha256 ?? receipt.dataset_snapshot ?? null), costBasis: null,
    evidencePath: evidence.path, evidenceSha256: evidence.sha256, metrics: rows.filter((row): row is MetricRow => row !== null),
  }
}

function readJob(dir: string, name: string, maxBytes: number, maxMetrics: number): ResultRow | null {
  const path = join(dir, name, 'result.json')
  const { value, sha256 } = readJson(path, maxBytes)
  const receipt = readJson(join(dir, name, 'receipt.json'), maxBytes).value
  return researchJobRow(value as Record<string, unknown>, receipt as Record<string, unknown>, { path, sha256 }, maxMetrics)
}

export function collectResearchJobs(config: SystemBConfig): { rows: ResultRow[]; source: SourceObservation } {
  const dir = join(config.stateDir, 'reports', 'research-jobs')
  const rows: ResultRow[] = []
  let skipped = 0
  for (const name of listNames(dir, JOB_NAME, config.maxJobs)) {
    try { const row = readJob(dir, name, config.maxFileBytes, config.maxMetrics); if (row) rows.push(row); else skipped++ } catch { skipped++ }
  }
  const watermark = rows.map(row => row.finishedAt).filter(Boolean).sort().at(-1) ?? null
  return { rows, source: { sourceId: SYSTEM_B_JOBS_SOURCE, system: 'system-b', location: dir, access: 'receipt and result files',
    records: rows.length, skipped, readError: null, watermark, inputSha256: null } }
}

export function collectModelRuns(config: SystemBConfig): { rows: ResultRow[]; source: SourceObservation } {
  const path = join(config.stateDir, 'reports', 'model-runs', 'ledger.tsv')
  const bytes = readBounded(path, config.maxFileBytes)
  const evidence = { path, sha256: bytesHash(bytes) }
  const records = tsvRecords(bytes.toString('utf8'))
  const rows = records.slice(-config.maxModelRuns).map(record => modelRunRow(record, evidence, config.maxMetrics)).filter((row): row is ResultRow => row !== null)
  const watermark = rows.map(row => row.createdAt).filter(Boolean).sort().at(-1) ?? null
  return { rows, source: { sourceId: SYSTEM_B_RUNS_SOURCE, system: 'system-b', location: path, access: 'tab-separated ledger',
    records: rows.length, skipped: records.length - rows.length, readError: records.length > config.maxModelRuns ? 'model_run_budget_reached' : null,
    watermark, inputSha256: evidence.sha256 } }
}
