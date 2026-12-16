import { candidateEvidence } from './quant_research_evidence.ts'
import { type ResearchRecord, count, digest, metrics, safeText, timestamp } from './quant_research_contract.ts'

type Evidence = { sourceId: string; receiptHash: string; artifactPath: string; observedAt: string; links: string[] }
const axis = (state: string, reason: string, asOf: string | null) => ({ state, reason, asOf })

export function base(data: any, evidence: Evidence, kind: ResearchRecord['kind']): ResearchRecord {
  return {
    id: safeText(data.run_id ?? data.cycle_id), sourceId: evidence.sourceId, kind,
    nightDate: typeof data.night_date === 'string' ? data.night_date : null,
    startedAt: timestamp(data.started_at ?? data.created_utc), finishedAt: timestamp(data.finished_at),
    unitStartedAt: null, unitFinishedAt: null, observedAt: evidence.observedAt, status: 'unknown',
    planner: axis('unknown', 'No planner receipt', null), execution: axis('unknown', 'No terminal job receipt', null),
    scientific: axis('unqualified', 'Human review remains necessary', null), gate: axis('unknown', 'No gate receipt', null),
    newTrials: null, launchedJobs: null, proposals: null, proposalDetails: [], plannerRounds: [],
    codeHash: typeof (data.release ?? data.git_commit) === 'string' ? safeText(data.release ?? data.git_commit) : null,
    dataHash: null, receiptHash: evidence.receiptHash,
    artifacts: [{ path: evidence.artifactPath, sha256: evidence.receiptHash }], metrics: {}, candidates: [],
    links: [...evidence.links], qualification: false, capitalAuthorized: false,
  }
}

/** Recorded rounds do not prove successful proposals. Inspect each bounded round receipt. */
export function systemA(data: any, evidence: Evidence, roundReceipt?: any): ResearchRecord {
  const row = base(data, evidence, 'cycle')
  const states: Record<string, ResearchRecord['status']> = {
    ok: 'completed', completed: 'completed', failed: 'failed', killed: 'killed', missed: 'missing',
    missing: 'missing', running: 'running', skipped: 'skipped', no_op: 'no_op', partial: 'partial',
  }
  row.status = states[data.status] ?? 'unknown'
  row.newTrials = count(data.trials_run)
  row.proposals = count(data.proposals)
  const completedRounds = count(data.rounds_done)
  const planned = count(data.rounds_planned)
  const complete = completedRounds !== null && planned !== null && planned > 0 && completedRounds === planned
  const rounds = Array.isArray(data.rounds) ? data.rounds : Array.isArray(roundReceipt?.rounds) ? roundReceipt.rounds : []
  row.plannerRounds = rounds.slice(0, 64).map((item: any) => ({
    id: safeText(item.round_id), proposed: count(item.n_proposed), evaluated: count(item.n_evaluated),
    state: typeof item.notes === 'string' && item.notes.includes('llm_error:') ? 'failed' : 'recorded',
    reason: safeText(item.notes), finishedAt: timestamp(item.finished_at),
  }))
  const fullReceipt = completedRounds !== null && completedRounds > 0 && row.plannerRounds.length === completedRounds && rounds.length === completedRounds
  const failed = row.plannerRounds.filter(item => item.state === 'failed').length
  if (fullReceipt && row.plannerRounds.every(item => item.proposed !== null)) {
    row.proposals = row.plannerRounds.reduce((sum, item) => sum + item.proposed!, 0)
  }
  row.planner = axis(failed ? fullReceipt && failed === completedRounds ? 'failed' : 'partial_failure' : complete ? 'rounds_recorded' : 'unknown',
    failed ? `${failed} recorded rounds contain LLM errors; successful proposals need separate evidence`
      : complete ? 'All round records exist; their count does not prove successful proposals' : 'Round completion unproved', row.startedAt)
  row.execution = axis(row.newTrials === 0 ? 'no_new_trials' : 'reported_trials',
    row.newTrials === 0 ? 'No new research trial ran in this cycle' : 'Cycle trial count is not a terminal job receipt', row.startedAt)
  row.gate = axis(row.status === 'failed' ? 'failed' : row.status === 'killed' ? 'killed' : 'unknown',
    safeText(data.reason) || (row.status === 'failed' ? 'The cycle failed; inspect its gate log' : 'Per-candidate gate acceptance unproved'), row.finishedAt)
  row.metrics = metrics(data, ['duration_seconds', 'rounds_done', 'rounds_planned', 'trials_errored', 'trials_run'])
  if (rounds.length) row.metrics.round_receipts = rounds.length
  if (failed) row.metrics.failed_llm_rounds = failed
  row.candidates = (Array.isArray(data.discoveries) ? data.discoveries : []).slice(0, 16).map((item: any) => ({
    trialId: safeText(item.trial_id), origin: row.newTrials === 0 ? 'reassessed' : 'unknown',
    verdict: safeText(item.verdict), title: safeText(item.title), humanReviewOnly: true,
    metrics: metrics(item, ['net_sharpe_ann', 'gross_mean_daily_bps', 'friction_mean_daily_bps', 'net_of_friction_mean_daily_bps']),
  }))
  row.scientific = axis(row.candidates.length ? 'reported_human_review' : 'no_candidate_receipt',
    row.candidates.length ? 'Discovery reports require artifact and independent gate review; fee-free research is preserved' : 'No candidate result in the cycle report', row.startedAt)
  return row
}

/** A no-op controller receipt never becomes an executed or successful research job. */
export function systemB(data: any, evidence: Evidence, receipt?: any): ResearchRecord {
  const row = base(data, evidence, 'cycle')
  const jobs = Array.isArray(data.research_jobs) ? data.research_jobs : null
  const launches = Array.isArray(data.launched) ? data.launched : null
  row.launchedJobs = launches?.length ?? null
  const proposals = Array.isArray(data.kai_experiment_proposals) ? data.kai_experiment_proposals
    : Array.isArray(data.kai_proposals) ? data.kai_proposals : null
  row.proposals = proposals?.length ?? null
  row.proposalDetails = (proposals ?? []).slice(0, 32).map((item: any) => ({
    id: safeText(item.proposal_id ?? item.id), modelId: safeText(item.model_id),
    accepted: typeof item.accepted === 'boolean' ? item.accepted : null,
    executable: typeof item.executable === 'boolean' ? item.executable : null, reason: safeText(item.reason),
  }))
  row.codeHash = typeof receipt?.git_commit === 'string' ? safeText(receipt.git_commit) : row.codeHash
  row.status = data.outcome === 'no_op' && launches?.length === 0 && jobs?.length === 0 ? 'no_op'
    : Array.isArray(data.errors) && data.errors.length ? 'failed' : 'unknown'
  row.planner = axis(receipt?.status === 'completed' ? 'completed' : 'reported',
    'Controller completion does not prove job execution', row.startedAt)
  row.execution = axis(row.status === 'no_op' ? 'no_jobs' : 'terminal_receipts_required',
    row.status === 'no_op' ? 'No new job launched or completed in this cycle' : 'Inspect each job terminal receipt', row.startedAt)
  row.scientific = axis('no_new_result', 'Proposals and model improvements are not research results', row.startedAt)
  row.metrics = {}
  if (launches) row.metrics.launched_jobs = launches.length
  if (jobs) row.metrics.reported_jobs = jobs.length
  if (Array.isArray(data.errors)) row.metrics.errors = data.errors.length
  if (Array.isArray(data.kai_experiment_proposals)) row.metrics.reported_experiment_proposals = data.kai_experiment_proposals.length
  if (Array.isArray(data.kai_model_improvements)) row.metrics.reported_model_improvements = data.kai_model_improvements.length
  return row
}

/** EMA manual receipts retain unqualified, scenario-only historical research labels. */
export function emaManual(data: any, evidence: Evidence, training: any, source: any, run: any): ResearchRecord {
  const row = base({ run_id: run.run_id ?? evidence.artifactPath }, evidence, 'manual')
  if (data.research !== true || data.qualification !== false || source.holdout_read !== false) throw new Error('ema_research_contract_invalid')
  row.status = run.completed === true ? 'completed' : 'unknown'
  row.execution = axis(row.status, 'Manual historical research; this is not an autonomous nightly job', row.startedAt)
  row.scientific = axis('unqualified_research', 'Scenario costs and a selected subset do not qualify full v1', null)
  row.gate = axis('not_qualified', 'No production, promotion, or sealed holdout authority', null)
  row.codeHash = training.code?.code_hash ?? null
  row.dataHash = /^[a-f0-9]{64}$/.test(source.source_hash ?? '') ? source.source_hash : null
  row.newTrials = row.status === 'completed' ? 1 : null
  row.launchedJobs = row.status === 'completed' ? 1 : null
  row.metrics = metrics(training.metrics ?? {}, ['pr_auc', 'roc_auc', 'brier', 'top20_precision'])
  for (const name of ['B0_1x', 'B1_1x']) {
    const result = data.results?.[name]
    if (result) for (const [key, value] of Object.entries(metrics(result, ['trades', 'mean_return', 'max_drawdown']))) row.metrics[name + '_' + key] = value
  }
  return row
}

/** Reuse the existing Cockpit's independent execution/scientific/confirmation axes. */
export function systemBJobs(data: any, evidence: Evidence): ResearchRecord[] {
  if (data.read_error || !Array.isArray(data.data)) throw new Error('job_view_invalid')
  return data.data.slice(0, 32).map((job: any) => {
    const row = base({ run_id: job.request_id, started_at: job.created_at, finished_at: job.finished_at }, evidence, 'job')
    const execution = job.axes?.execution?.state
    row.status = execution === 'completed' ? 'completed' : execution === 'failed' ? 'failed' : 'unknown'
    row.execution = axis(safeText(execution) || 'unknown', safeText(job.axes?.execution?.label), timestamp(job.axes?.execution?.as_of))
    row.scientific = axis(safeText(job.axes?.scientific?.state) || 'unknown', safeText(job.axes?.scientific?.label), timestamp(job.axes?.scientific?.as_of))
    row.gate = axis('confirmation_' + (safeText(job.axes?.confirmation?.state) || 'unknown'), 'Historical immutable result; confirmation and capital remain separate', null)
    for (const metric of Array.isArray(job.headline_metrics) ? job.headline_metrics : []) {
      if (typeof metric.value === 'number' && Number.isFinite(metric.value)) row.metrics[safeText(metric.metric_id, 80)] = metric.value
    }
    const detail = job.detail ?? job
    const quality = job.review_sections?.data_quality
    const identity = detail.identity ?? {}
    const manifest = Array.isArray(detail.output_manifest) ? detail.output_manifest : []
    const report = { ...row.metrics, n_samples: job.sample_size,
      data: { datasets: quality?.dataset ? [{ id: identity.dataset_snapshot, ...quality.dataset, hash_method: 'reported_dataset_sha256' }] : [] },
      version: job.proposal_hash, source: { revision: identity.code_commit },
      source_sha256: identity.source_snapshot_manifest_sha256 ?? job.source_sha256,
      data_sha256: quality?.dataset?.sha256 ?? job.data_sha256,
      artifact_sha256: manifest.find((item: any) => item.logical_name === 'result_json')?.sha256 ?? job.artifact_sha256,
      baseline_id: (Array.isArray(detail.metrics) ? detail.metrics : []).find((item: any) => item.baseline)?.baseline?.request_id ?? job.baseline_id,
      comparison_state: detail.comparison?.verdict?.state,
      oos_state: job.out_of_sample, validation_state: job.axes?.scientific?.state }
    const win = (Array.isArray(job.headline_metrics) ? job.headline_metrics : []).find((item: any) => item.metric_id === 'win_rate')
    if (win?.unit === 'fraction' && typeof report.win_rate === 'number') report.win_rate *= 100
    else if (win?.unit !== 'percent') delete report.win_rate
    const candidate = candidateEvidence(report, 'btf')
    const nativeReceipt = (Array.isArray(detail.source_observations) ? detail.source_observations : []).find((item: any) => item.name === 'receipt')
    row.receiptHash = /^[a-f0-9]{64}$/.test(nativeReceipt?.sha256 ?? '') ? nativeReceipt.sha256
      : digest({ id: job.request_id, version: job.proposal_hash ?? null, metrics: row.metrics, execution: row.execution, scientific: row.scientific })
    row.artifacts.push({ path: 'cockpit:' + row.id + '/receipt', sha256: row.receiptHash })
    if (job.detail_state && job.detail_state !== 'recorded') candidate.reasons.push('Cockpit detail is missing or rejected')
    row.codeHash = typeof identity.code_commit === 'string' ? safeText(identity.code_commit) : null
    row.dataHash = candidate.dataHash
    for (const artifact of (Array.isArray(job.review_artifacts) ? job.review_artifacts : []).slice(0, 16)) {
      if (/^[a-f0-9]{64}$/.test(artifact.sha256)) row.artifacts.push({ path: safeText(artifact.uri, 512), sha256: artifact.sha256 })
    }
    for (const artifact of manifest.slice(0, 8)) {
      if (/^[a-f0-9]{64}$/.test(artifact.sha256)) row.artifacts.push({ path: 'cockpit:' + row.id + '/' + safeText(artifact.logical_name), sha256: artifact.sha256 })
    }
    row.links = [...row.links, ...(Array.isArray(job.review_artifacts) ? job.review_artifacts.map((item: any) => safeText(item.uri, 1024)) : [])].slice(0, 16)
    row.candidates = [{ trialId: safeText(job.request_id), origin: 'unknown', verdict: row.scientific.state,
      title: safeText(job.model_id), metrics: row.metrics, humanReviewOnly: true, evidence: candidate }]
    return row
  })
}
