import {validateWorkflowPolicy, validateWorkflowSource, sourceIdentity, type ApprovedWorkflow, type WorkflowSource} from './taskboard_release_workflow.ts'
import type {BaseProof} from './taskboard_merge_proof.ts'
import { bindDirectRequester, type RuntimeConfigResolver } from '../runtime/runtime_config_plane.ts'

export type Api = (method: string, path: string, body?: unknown) => Promise<any>
export type ReleaseTarget = {task: number; repo: string; pr: number; head: string; requested_at: number}
export type RepoFlowPolicy = {auto_merge: boolean; ci_jobs: string[]; ci_workflows: Record<string,ApprovedWorkflow>}
export type ReleasePolicy = {revision: number; actor: string; reviewers: {code: string[]; security: string[]}; repos: Record<string, RepoFlowPolicy>; max_pages: number; page_size: number; green_stall_ms: number; pending_stall_ms: number; fix_round_limit: number; ci_evidence_max_age_ms: number}
const requireGate = (condition: unknown, reason: string): void => {if (!condition) throw Error(reason)}

export async function readReleasePolicy(resolver: Pick<RuntimeConfigResolver, 'config'>, agentId: string): Promise<ReleasePolicy> {
  const r = await resolver.config({requester: bindDirectRequester(agentId), key: 'taskboard.release-flow', target: 'taskboard.release-flow'})
  requireGate(r.found === true && r.stale === false && r.fallback === false && r.wildcard_match === false && Number.isSafeInteger(r.effective_revision) && Number(r.effective_revision) > 0 && r.migration_mode === 'store', 'release_policy_unavailable')
  const v = r.value as ReleasePolicy
  requireGate(v && typeof v === 'object' && /^[a-z0-9-]+$/.test(v.actor) && v.reviewers && v.repos, 'release_policy_invalid')
  for (const role of ['code', 'security'] as const) requireGate(Array.isArray(v.reviewers[role]) && v.reviewers[role].length > 0 && v.reviewers[role].every(id => /^[a-z0-9-]+$/.test(id)), 'release_reviewers_invalid')
  for (const [repo,p] of Object.entries(v.repos)) requireGate(/^[A-Za-z0-9_][A-Za-z0-9_.-]*\/[A-Za-z0-9_][A-Za-z0-9_.-]*$/.test(repo) && typeof p.auto_merge === 'boolean' && Array.isArray(p.ci_jobs) && p.ci_jobs.length > 0 && p.ci_jobs.every(x => typeof x === 'string' && x.includes('/')), 'release_repo_invalid')
  for (const p of Object.values(v.repos)) validateWorkflowPolicy(p)
  for (const key of ['max_pages','page_size','green_stall_ms','pending_stall_ms','fix_round_limit','ci_evidence_max_age_ms'] as const) requireGate(Number.isSafeInteger(v[key]) && v[key] > 0 && v[key] <= 2147483647, 'release_limits_invalid')
  return {...v, revision: r.effective_revision!}
}

/** Read every page. A truncated or repeated page cannot authorize a merge. */
export async function listAll(api: Api, path: string, policy: Pick<ReleasePolicy, 'max_pages' | 'page_size'>, field?: string): Promise<any[]> {
  const all: any[] = [], seen = new Set<number>()
  for (let page = 1; page <= policy.max_pages; page++) {
    const body = await api('GET', `${path}${path.includes('?') ? '&' : '?'}limit=${policy.page_size}&page=${page}`)
    const rows = field ? body?.[field] : body
    requireGate(Array.isArray(rows), 'inventory_invalid')
    for (const row of rows) {requireGate(Number.isSafeInteger(row.id) && !seen.has(row.id), 'inventory_repeated'); seen.add(row.id); all.push(row)}
    if (field && Number.isSafeInteger(body.total_count) && all.length === body.total_count) return all
    if (!rows.length) return all
  }
  throw Error('inventory_truncated')
}

/** Taskboard V2 uses an exclusive numeric ID cursor. The corrected producer returns
 * the last included ID. Older producers return the first omitted ID.
 * Always resume after the last included ID to preserve every row. */
export async function listAllCursors(api: Api, path: string, policy: ReleasePolicy): Promise<any[]> {
  const all: any[] = [], ids = new Set<number>(), cursors = new Set<string>()
  let cursor: string | null = null
  for (let page = 0; page < policy.max_pages; page++) {
    const body = await api('GET', `${path}?limit=${policy.page_size}${cursor === null ? '' : `&cursor=${encodeURIComponent(cursor)}`}`)
    requireGate(Array.isArray(body?.items) && Object.hasOwn(body, 'next_cursor'), 'inventory_invalid')
    requireGate(policy.page_size <= 100 && body.items.length <= policy.page_size, 'inventory_invalid')
    for (const row of body.items) {
      requireGate(Number.isSafeInteger(row.id) && row.id > Number(cursor ?? 0) && (all.length === 0 || row.id > all.at(-1).id) && !ids.has(row.id), 'inventory_repeated')
      ids.add(row.id); all.push(row)
    }
    if (body.next_cursor === null) return all
    requireGate(typeof body.next_cursor === 'string' && body.next_cursor.length > 0 && !cursors.has(body.next_cursor) && body.items.length > 0, 'inventory_cursor_invalid')
    const lastId = body.items.at(-1).id
    requireGate(/^\d+$/.test(body.next_cursor) && Number.isSafeInteger(Number(body.next_cursor)) && Number(body.next_cursor) >= lastId, 'inventory_cursor_invalid')
    requireGate(cursor === null || lastId > Number(cursor), 'inventory_cursor_invalid')
    cursor = String(lastId); cursors.add(body.next_cursor)
  }
  throw Error('inventory_truncated')
}

// The producer must read current native state, including jobs without a task.
// Historical ActionTask lists cannot safely implement this contract.
export type CurrentCiReader = (target: ReleaseTarget, policy: ReleasePolicy) => Promise<unknown>
/** Normal-reader adapter output. This contract does not certify a deployed provider. */
type NativeTimes = {created: number; updated: number; started: number; stopped: number}
export type CurrentCiEvidence = {
  schema: 'alloyium.current-ci.v2'; complete: true; total_count: number;
  repository: string; pr: number; source_ref: string; head: string;
  source_repository: string; source_branch: string; base_ref: string;
  event: string; observed_at: string;
  provenance: 'forgejo-native-actions-v1';
  runs: (NativeTimes & {id: number; run_number: number; repository: string; pr: number;
    source_ref: string; source_repository: string; source_branch: string; base_ref: string;
    head: string; event: string; trigger_event: string; branch: string; workflow: string; status: string;
    workflow_source: WorkflowSource; complete: true; total_count: number;
    jobs: (NativeTimes & {id: number; run_id: number; head: string; attempt: number;
      name: string; job_id: string; task_id: number; status: string})[]})[]
}
export type CiObservation = {evidence: CurrentCiEvidence; validated_at: string}
export type GreenCiProof = {identity: string; observation: CiObservation}

/** Use a new clock reading after all awaited premerge work. Reads remain non-atomic. */
function assertCiFresh(observedAt: string, maxAgeMs: number): void {
  const observed = Date.parse(observedAt), now = Date.now()
  requireGate(Number.isSafeInteger(maxAgeMs) && maxAgeMs > 0 && maxAgeMs <= 2147483647
    && typeof observedAt === 'string' && /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{3})?Z$/.test(observedAt)
    && Number.isFinite(observed) && new Date(observed).toISOString() === (observedAt.length === 20 ? observedAt.replace('Z', '.000Z') : observedAt)
    && observed <= now && now - observed <= maxAgeMs, 'ci_current_observation_invalid')
}
export async function currentGreenJobs(read: CurrentCiReader | undefined, target: ReleaseTarget, policy: ReleasePolicy, tasks: any[], pr?: any): Promise<GreenCiProof> {
  requireGate(read, 'ci_current_attempt_unsupported')
  const evidence = structuredClone(await read!(target, policy)) as CurrentCiEvidence
  const positive = (n: unknown) => Number.isSafeInteger(n) && Number(n) > 0
  const observed = Date.parse(evidence?.observed_at)
  requireGate(evidence?.schema === 'alloyium.current-ci.v2' && evidence.provenance === 'forgejo-native-actions-v1', 'ci_current_provenance_invalid')
  assertCiFresh(evidence.observed_at, policy.ci_evidence_max_age_ms)
  requireGate(evidence.complete === true && Array.isArray(evidence.runs) && positive(evidence.total_count) && evidence.total_count === evidence.runs.length && evidence.total_count <= policy.max_pages * policy.page_size, 'ci_current_attempt_incomplete')
  requireGate(evidence.repository === target.repo && evidence.pr === target.pr && evidence.head === target.head && evidence.event === 'pull_request' && evidence.source_ref === `refs/pull/${target.pr}/head`
    && typeof pr?.head?.ref === 'string' && pr.head.ref.length > 0 && typeof pr.head.repo?.full_name === 'string'
    && evidence.source_repository === pr.head.repo.full_name && evidence.source_branch === pr.head.ref && evidence.base_ref === pr.base.ref, 'ci_current_binding_invalid')
  const timesValid = (v: NativeTimes) => [v.created,v.updated,v.started,v.stopped].every(positive)
    && v.created <= v.started && v.started <= v.stopped && v.stopped <= v.updated && v.updated * 1000 <= observed
  // Pinned provider modules/actions/workflows.go maps these two raw events to the PR trigger.
  const keys = new Set<string>(), runs = new Set<number>(), numbers = new Set<number>(), jobs = new Set<number>(), taskIds = new Set<number>()
  const repoPolicy = structuredClone(policy.repos[target.repo])
  validateWorkflowPolicy(repoPolicy)
  const required = repoPolicy.ci_jobs
  const workflows = new Set<string>(), sourceSizes = new Map<string,number>()
  requireGate(required.length > 0 && new Set(required).size === required.length, 'ci_current_attempt_incomplete')
  for (const run of evidence.runs) {
    requireGate(positive(run.id) && !runs.has(run.id) && positive(run.run_number) && !numbers.has(run.run_number)
      && run.repository === evidence.repository && run.pr === evidence.pr && run.source_ref === evidence.source_ref
      && run.source_repository === evidence.source_repository && run.source_branch === evidence.source_branch && run.base_ref === evidence.base_ref
      && run.head === target.head && ['pull_request','pull_request_sync'].includes(run.event) && run.trigger_event === 'pull_request' && run.branch === `#${target.pr}` && run.status === 'success'
      && typeof run.workflow === 'string' && timesValid(run), 'ci_current_run_invalid')
    requireGate(run.complete === true && Array.isArray(run.jobs) && positive(run.total_count) && run.total_count === run.jobs.length && run.total_count <= policy.max_pages * policy.page_size, 'ci_current_attempt_incomplete')
    requireGate(Object.hasOwn(repoPolicy.ci_workflows,run.workflow) && !workflows.has(run.workflow), 'ci_workflow_invalid')
    validateWorkflowSource(run.workflow_source,repoPolicy.ci_workflows[run.workflow],target.repo,pr?.base?.repo?.id,target.head)
    for (const f of [run.workflow_source,...run.workflow_source.files]) {
      requireGate(!sourceSizes.has(f.path) || sourceSizes.get(f.path) === f.size, 'ci_workflow_invalid')
      sourceSizes.set(f.path,f.size)
    }
    requireGate([...sourceSizes.values()].reduce((a,b)=>a+b,0) <= 4194304, 'ci_workflow_invalid')
    workflows.add(run.workflow)
    runs.add(run.id); numbers.add(run.run_number)
    for (const job of run.jobs) {
      const key = `${run.workflow}/${job.job_id}`
      requireGate(positive(job.id) && !jobs.has(job.id) && !keys.has(key) && required.includes(key) && positive(job.task_id) && !taskIds.has(job.task_id) && job.status === 'success'
        && job.run_id === run.id && job.head === target.head && positive(job.attempt) && typeof job.name === 'string' && job.name.length > 0 && timesValid(job), 'ci_current_job_invalid')
      const task = tasks.find(t => t.id === job.task_id)
      requireGate(task && task.run_number === run.run_number && task.head_sha === target.head && task.workflow_id === run.workflow && task.name === job.name && task.status === 'success' && task.event === run.trigger_event && task.head_branch === run.branch, 'ci_current_task_invalid')
      requireGate(tasks.filter(t => t.id === job.task_id).length === 1, 'ci_current_task_invalid')
      keys.add(key); jobs.add(job.id); taskIds.add(job.task_id)
    }
  }
  requireGate(workflows.size === Object.keys(repoPolicy.ci_workflows).length, 'ci_workflow_invalid')
  requireGate(required.every(key => keys.has(key)), 'ci_current_attempt_incomplete')
  // Rebuild in canonical field order. Observation time may advance; every native binding must match.
  const times = (v: NativeTimes) => [v.created,v.updated,v.started,v.stopped]
  const identity = JSON.stringify([policy.revision,Object.entries(repoPolicy.ci_workflows).sort(([a],[b])=>a.localeCompare(b)).map(([k,w])=>[k,w.path,w.blob_sha,w.sha256,w.execution,w.files.map(f=>[f.path,f.blob_sha,f.sha256]).sort((a,b)=>a[0].localeCompare(b[0]))]),evidence.schema,evidence.provenance,evidence.repository,evidence.pr,evidence.source_ref,evidence.source_repository,evidence.source_branch,evidence.base_ref,evidence.head,evidence.event,evidence.complete,evidence.total_count,
    evidence.runs.map(r => [r.id,r.run_number,r.repository,r.pr,r.source_ref,r.source_repository,r.source_branch,r.base_ref,r.head,r.event,r.trigger_event,r.branch,r.workflow,r.status,r.complete,r.total_count,times(r),sourceIdentity(r.workflow_source),
      r.jobs.map(j => [j.id,j.run_id,j.head,j.attempt,j.name,j.job_id,j.task_id,j.status,times(j)]).sort((a,b) => Number(a[0])-Number(b[0]))]).sort((a,b) => Number(a[0])-Number(b[0]))])
  return {identity, observation: {evidence, validated_at: new Date(Date.now()).toISOString()}}
}

export function greenJobs(tasks: any[], target: ReleaseTarget, required: string[]): any[] {
  requireGate(required.length > 0, 'ci_inventory_empty')
  const latest = new Map<string, any>()
  for (const task of tasks) {
    if (task.head_sha !== target.head || task.event !== 'pull_request' || task.head_branch !== `#${target.pr}`) continue
    const key = `${task.workflow_id}/${task.name}`
    if (!latest.has(key) || latest.get(key).id < task.id) latest.set(key,task)
  }
  requireGate([...latest.entries()].every(([key, task]) => required.includes(key) || task.status === 'skipped'), 'ci_job_inventory_mismatch')
  return required.map(key => {const task = latest.get(key); requireGate(task?.status === 'success', 'ci_job_not_green'); return task})
}

export function decisiveReviews(reviews: any[]): any[] {
  const latest = new Map<string, any>()
  for (const review of reviews) {
    if (review.dismissed) continue
    const actor = review.user?.login
    requireGate(typeof actor === 'string' && actor.length > 0 && Number.isSafeInteger(review.id), 'review_identity_unknown')
    const submitted = Date.parse(review.submitted_at)
    requireGate(Number.isFinite(submitted), 'review_time_unknown')
    const previous = latest.get(actor)
    if (!previous || Date.parse(previous.submitted_at) < submitted || (Date.parse(previous.submitted_at) === submitted && previous.id < review.id)) latest.set(actor,review)
  }
  return [...latest.values()]
}
export function currentApprovals(reviews: any[], target: ReleaseTarget, policy: ReleasePolicy, author: string): any[] {
  const latest = new Map(decisiveReviews(reviews).map(review => [review.user.login, review]))
  requireGate(![...latest.values()].some(r => r.state === 'REQUEST_CHANGES'), 'review_changes_requested')
  const approvals = (['code','security'] as const).map(role => [...latest.values()].find(r => r.state === 'APPROVED' && r.official === true && r.stale !== true && r.commit_id === target.head && policy.reviewers[role].includes(r.user?.login) && r.user.login !== author && r.user.login !== policy.actor))
  requireGate(approvals.every(Boolean) && approvals[0].user.login !== approvals[1].user.login, 'review_approval_missing')
  return approvals
}

export function assertReleasePr(pr: any, target: ReleaseTarget): void {
  requireGate(typeof pr.user?.login === 'string' && pr.user.login.length > 0, 'pr_author_unknown')
  requireGate(pr.state === 'open' && pr.merged === false && !pr.draft && !pr.work_in_progress, 'pr_not_open')
  requireGate(pr.head?.sha === target.head && pr.base?.repo?.full_name === target.repo, 'pr_binding_changed')
  requireGate(typeof pr.base?.ref === 'string' && pr.base.ref.startsWith('release-'), 'base_not_release')
  requireGate(pr.mergeable === true, 'pr_not_mergeable')
}

/** Run on the dispatcher host with its separate orchestrator credential. */
export async function gatedReleaseMerge(target: ReleaseTarget, policy: ReleasePolicy, api: Api, checkpoint?: (record: Record<string, unknown>) => Promise<void>, proveBase?: (target: ReleaseTarget, base: string, actor: string) => Promise<BaseProof>, readCurrentCi?: CurrentCiReader, taskboardReady?: () => Promise<boolean>) {
  requireGate(policy.repos[target.repo]?.auto_merge === true, 'auto_merge_disabled')
  const root = `/repos/${target.repo}`, actor = await api('GET','/user')
  requireGate(actor.login === policy.actor && actor.is_admin === false, 'merge_actor_mismatch')
  const pr = await api('GET',`${root}/pulls/${target.pr}`)
  assertReleasePr(pr,target)
  const branch = await api('GET', `${root}/branches/${encodeURIComponent(pr.base.ref)}`)
  requireGate(branch.protected === true, 'base_not_protected')
  const baseTip = branch.commit?.id
  requireGate(/^[a-f0-9]{40}$/.test(baseTip ?? ''), 'base_tip_unknown')
  const reviews = await listAll(api,`${root}/pulls/${target.pr}/reviews`,policy)
  const approvals = currentApprovals(reviews,target,policy,pr.user?.login)
  const tasks = await listAll(api,`${root}/actions/tasks`,policy,'workflow_runs')
  const currentCi = await currentGreenJobs(readCurrentCi,target,policy,tasks,pr)
  const ci = currentCi.observation.evidence.runs.flatMap(r => r.jobs.map(j => ({id:j.task_id})))
  const summary = await api('GET',`${root}/commits/${target.head}/status`)
  requireGate(summary.state === 'success' && summary.sha === target.head, 'ci_summary_not_green')
  requireGate(proveBase, 'base_proof_unavailable')
  const proof = await proveBase!(target,baseTip,actor.login)
  requireGate(proof.base === baseTip && proof.head === target.head && ['ancestor','equal-merge-tree'].includes(proof.mode), 'base_proof_binding_invalid')
  const current = await api('GET',`${root}/pulls/${target.pr}`)
  assertReleasePr(current,target)
  requireGate(current.base.sha === pr.base.sha && current.base.ref === pr.base.ref, 'base_changed')
  const latestBase = await api('GET',`${root}/branches/${encodeURIComponent(pr.base.ref)}`)
  requireGate(latestBase.protected === true && latestBase.commit?.id === baseTip, 'base_tip_changed')
  const ciProof = {current_ci: JSON.parse(currentCi.identity), ci_workflow_policy: structuredClone(policy.repos[target.repo].ci_workflows), ci_freshness_policy: {revision: policy.revision, max_age_ms: policy.ci_evidence_max_age_ms}, ci_observations: [currentCi.observation]}
  const intent = {authorization: `runtime-config:${policy.revision}`, executor: actor.login, head: target.head, approvals: approvals.map(r => r.id), ci_tasks: ci.map(t => t.id), ...ciProof, base_tip:baseTip, base_ref:pr.base.ref, base_proof:proof}
  await checkpoint?.(intent)
  const latestTasks = await listAll(api,`${root}/actions/tasks`,policy,'workflow_runs')
  const latestCi = await currentGreenJobs(readCurrentCi,target,policy,latestTasks,current)
  requireGate(latestCi.identity === currentCi.identity, 'ci_current_attempt_changed')
  ciProof.ci_observations.push(latestCi.observation)
  const latestApprovals = currentApprovals(await listAll(api,`${root}/pulls/${target.pr}/reviews`,policy),target,policy,pr.user.login)
  requireGate(JSON.stringify(latestApprovals) === JSON.stringify(approvals), 'review_approvals_changed')
  requireGate(taskboardReady && await taskboardReady(), 'taskboard_readiness_changed')
  // Persist both separate observations for recovery before the final synchronous freshness gate.
  await checkpoint?.({...intent, ...ciProof})
  assertCiFresh(latestCi.observation.evidence.observed_at, ciProof.ci_freshness_policy.max_age_ms)
  await api('POST',`${root}/pulls/${target.pr}/merge`,{Do: 'merge', head_commit_id: target.head})
  const merged = await api('GET',`${root}/pulls/${target.pr}`)
  requireGate(merged.merged === true && merged.head.sha === target.head && /^[a-f0-9]{40,64}$/.test(merged.merge_commit_sha ?? '') && merged.merged_by?.login === actor.login, 'merge_result_unknown')
  const mergedBase = await api('GET',`${root}/branches/${encodeURIComponent(pr.base.ref)}`)
  requireGate(mergedBase.commit?.id === merged.merge_commit_sha, 'merged_base_unknown')
  const record = {base_tip:baseTip,base_proof:proof,authorization: `runtime-config:${policy.revision}`, executor: actor.login, actor: merged.merged_by?.login, head: target.head, approvals: approvals.map(r => r.id), ci_tasks: ci.map(t => t.id), ...ciProof, merge_sha: merged.merge_commit_sha}
  await api('POST',`${root}/issues/${target.pr}/comments`,{body: `Merge record\n\n${JSON.stringify(record)}`})
  return record
}

export function stallReason(now: number, target: ReleaseTarget, greenSince: number | null, hasReview: boolean, policy: ReleasePolicy): string | null {
  if (greenSince !== null && !hasReview && now - greenSince > policy.green_stall_ms) return 'green_unreviewed'
  if (now - target.requested_at > policy.pending_stall_ms) return 'review_pending'
  return null
}
