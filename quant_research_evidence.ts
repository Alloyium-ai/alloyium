import { count, digest, metrics, safeText, timestamp, type ResearchRecord } from './quant_research_contract.ts'

import { candidateEvidenceSchema, type CandidateEvidence } from './quant_research_evidence_contract.ts'
export { candidateEvidenceSchema } from './quant_research_evidence_contract.ts'
const finite = (value: unknown): number | null => typeof value === 'number' && Number.isFinite(value) ? value : null
const text = (value: unknown): string | null => safeText(value, 1024) || null
const hash = (value: unknown): string | null => typeof value === 'string' && /^[a-f0-9]{64}$/.test(value) ? value : null

/** Source mappings are explicit; percentages and fractions never share a heuristic. */
export function candidateEvidence(raw: any, mapping: 'auto' | 'altcoin' | 'btf'): CandidateEvidence {
  const values = mapping === 'auto' ? raw.aggregate?.trading ?? {} : raw
  const sharpe = finite(mapping === 'auto' ? values.sharpe_ratio : values.net_sharpe_ann ?? values.sharpe)
  const winrate = finite(mapping === 'altcoin' ? values.winrate_percent : values.win_rate)
  // Auto schema TradingMetrics.win_rate is a fraction. Cockpit win_rate uses its metric unit.
  const winratePercent = mapping === 'auto' && winrate !== null ? winrate * 100 : winrate
  const validWinrate = winratePercent !== null && winratePercent >= 0 && winratePercent <= 100 ? winratePercent : null
  const reasons: string[] = []
  const receipt = raw.worker_receipt
  const sourceHash = hash(receipt?.source?.evaluator_sha256 ?? raw.source?.evaluator_sha256 ?? raw.source_sha256)
  const datasets = receipt?.data?.datasets ?? raw.data_provenance?.datasets ?? raw.data?.datasets
  const inputs = Array.isArray(datasets) ? datasets : []
  if (inputs.length > 32) reasons.push('Dataset input inventory exceeds the 32-entry view limit')
  const dataInputs = inputs.slice(0, 32).map((item: any) => ({ id: safeText(item.id ?? String(item.symbol) + '/' + String(item.timeframe)),
    sha256: hash(item.sha256), expectedSha256: hash(item.expected_sha256), hashMethod: text(item.hash_method),
    rows: count(item.rows), start: text(item.start), end: text(item.end) }))
  const dataHash = hash(raw.data?.sha256 ?? raw.data_sha256) ?? (inputs.length === 1 ? hash(inputs[0].sha256) : null)
  const artifactHash = hash(receipt?.artifact_sha256 ?? raw.artifact_sha256)
  const sampleSize = mapping === 'auto' ? count(values.trade_count) : count(raw.n_samples ?? raw.trade_count)
  const validity = values.metric_validity?.sharpe_ratio
  const confidence = raw.confidence_interval
  const confidenceInterval = Array.isArray(confidence) && confidence.length === 2 && confidence.every((n: unknown) => finite(n) !== null)
    && confidence[0] <= confidence[1] ? confidence : null
  if (confidence !== undefined && confidenceInterval === null) reasons.push('Reported confidence interval is invalid')
  if (validity && validity !== 'valid') reasons.push('Reported Sharpe validity: ' + safeText(validity))
  if (validWinrate === null) reasons.push('Winrate is missing or invalid')
  if (sharpe === null) reasons.push('Sharpe is missing or invalid')
  if (sampleSize === null || sampleSize < 30) reasons.push('Sample size is missing or below 30')
  if (!sourceHash) reasons.push('Source hash is unknown')
  if (!dataHash) reasons.push('Data hash is unknown')
  if (!artifactHash) reasons.push('Model artifact hash is unknown')
  const outOfSample = text(raw.out_of_sample ?? raw.oos_state)
  const baseline = text(raw.baseline_id)
  if (!outOfSample) reasons.push('OOS validation is unknown')
  if (!baseline) reasons.push('Comparable baseline is unknown')
  const reviewThreshold = (validWinrate !== null && validWinrate > 50) || (sharpe !== null && sharpe > 1.01)
  if (!reviewThreshold) reasons.push('Reported metrics do not exceed the review threshold')
  if (raw.status === 'failed' || raw.llm_analysis?.verdict === 'discard') reasons.push('The source rejected this result')
  return candidateEvidenceSchema.parse({ candidateVersion: text(receipt?.config_sha256 ?? raw.config_sha256 ?? raw.version), dataInputs,
    aggregation: text(values.metric_metadata?.aggregation), comparisonState: text(raw.comparison_state),
    sourceRevision: text(receipt?.source?.revision ?? raw.source?.revision), historicalOrigin: text(receipt?.source?.historical_source_origin ?? raw.source?.historical_source_origin), sourceHash, dataHash,
    artifactHash, sampleUnit: sampleSize === null ? 'unknown' : mapping === 'auto' || count(raw.n_samples) === null ? 'trades' : 'samples', sampleSize, winratePercent: validWinrate, sharpe, reviewThreshold,
    interval: text(values.metric_metadata?.timeframe ?? (Array.isArray(values.metric_metadata?.timeframes) ? values.metric_metadata.timeframes.join(',') : undefined) ?? values.metric_metadata?.interval ?? raw.interval),
    metricValidity: text(validity), metricVersion: text(values.metric_metadata?.version), outOfSample, baseline,
    validation: text(raw.validation_state),
    confidenceInterval,
    grossReturn: finite(raw.gross_mean_daily_bps),
    costs: { tradingFeeBps: 0, reportedFeeBps: mapping === 'auto' && finite(raw.config?.fee_pct) !== null ? raw.config.fee_pct * 10000 : finite(raw.fee_bps), fundingBps: finite(raw.funding_bps),
      spreadBps: finite(raw.spread_bps), slippageBps: finite(raw.slippage_bps), executionBps: finite(raw.execution_bps),
      policy: 'operator_bitunix_zero_trading_fee' }, freshness: 'unknown', reasons })
}

/** Enrich Altcoin native summaries without reading the ledger or sealed data. */
export function enrichAltcoin(row: ResearchRecord, raw: any): ResearchRecord {
  const seen = new Set<string>()
  const items = [...(Array.isArray(raw.discoveries) ? raw.discoveries : []), ...(Array.isArray(raw.top) ? raw.top : [])]
  row.candidates = items.slice(0, 16).map(item => {
    const id = safeText(item.trial_id)
    const evidence = candidateEvidence(item, 'altcoin')
    if (seen.has(id)) evidence.reasons.push('Duplicate source candidate retained')
    seen.add(id)
    return { trialId: id, origin: row.newTrials === 0 ? 'reassessed' : 'unknown', verdict: safeText(item.verdict),
      title: safeText(item.title), metrics: metrics(item, ['net_sharpe_ann', 'gross_mean_daily_bps', 'friction_mean_daily_bps',
        'net_of_friction_mean_daily_bps']), humanReviewOnly: true as const, evidence }
  })
  return row
}

/** Exported Mongo ExperimentDocument records retain their native experiment identities. */
export function autoExperiments(data: any, makeBase: (raw: any) => ResearchRecord): ResearchRecord[] {
  if (data.read_error) throw new Error('auto_database_unavailable')
  if (!Array.isArray(data.experiments) || data.experiments.length > 32) throw new Error('auto_export_invalid')
  const seen = new Set<string>()
  return data.experiments.map((value: any, index: number) => {
    const raw = value && typeof value === 'object' && !Array.isArray(value) ? value : {}
    const invalid = typeof raw.experiment_id !== 'string' || !raw.aggregate || !raw.config
    const experimentId = typeof raw.experiment_id === 'string' ? raw.experiment_id : 'invalid-record-' + index
    const row = makeBase({ run_id: experimentId, started_at: raw.created_at, finished_at: raw.completed_at })
    row.receiptHash = hash(raw.worker_receipt_sha256) ?? hash(raw.native_document_sha256) ?? digest(raw)
    row.artifacts.push({ path: 'auto-experiment:' + safeText(raw.experiment_id), sha256: row.receiptHash })
    row.status = ['completed', 'failed', 'running'].includes(raw.status) ? raw.status : 'unknown'
    const terminal = raw.worker_receipt
    if (raw.job_id && !terminal && row.status === 'completed') row.status = 'unknown'
    if (terminal) row.status = terminal.status === 'failed' && timestamp(terminal.terminal_at) ? 'failed'
      : terminal.status === 'succeeded' && terminal.reconciled === true && timestamp(terminal.terminal_at) ? 'completed' : 'unknown'
    if (terminal && typeof raw.worker_receipt_sha256 === 'string') row.artifacts.push({ path: safeText(raw.worker_receipt_ref), sha256: raw.worker_receipt_sha256 })
    row.execution = { state: row.status, reason: terminal ? 'Matched Auto worker receipt; terminal reconciliation stays explicit' : 'Stored Mongo status; worker reconciliation remains separate', asOf: timestamp(raw.completed_at) }
    row.scientific = { state: 'unqualified', reason: 'Cross-validation and stored ratios require independent review', asOf: null }
    const evidence = candidateEvidence(raw, 'auto')
    if (invalid) {
      row.status = 'unknown'
      row.execution = { state: 'invalid_source_record', reason: 'Native Auto document is missing config, aggregate or identity', asOf: row.finishedAt }
      evidence.reasons.push('Native Auto document is missing config, aggregate or identity')
    }
    if (terminal?.status === 'failed') evidence.reasons.push('The worker terminal receipt records failure')
    if (terminal?.output_paths?.model && evidence.artifactHash) row.artifacts.push({ path: safeText(terminal.output_paths.model, 512), sha256: evidence.artifactHash })
    if (seen.has(raw.experiment_id)) evidence.reasons.push('Duplicate source candidate retained')
    seen.add(raw.experiment_id)
    row.codeHash = evidence.sourceHash
    row.dataHash = evidence.dataHash
    row.metrics = metrics(raw.aggregate?.trading ?? {}, ['sharpe_ratio', 'win_rate', 'trade_count', 'max_drawdown_pct'])
    row.candidates = [{ trialId: row.id, origin: 'unknown', verdict: safeText(raw.llm_analysis?.verdict),
      title: safeText(raw.config?.model_type), metrics: row.metrics, humanReviewOnly: true, evidence }]
    return row
  })
}
