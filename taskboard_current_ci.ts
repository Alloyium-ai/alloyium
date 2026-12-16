import {validateWorkflowPolicy, workflowCollector} from './taskboard_release_workflow.ts'
import type {Api, CurrentCiReader, CurrentCiEvidence} from './taskboard_release_flow.ts'

const check = (ok: unknown): void => {if (!ok) throw Error('ci_current_provider_invalid')}
const positive = (v: unknown) => Number.isSafeInteger(v) && Number(v) > 0
const natural = (v: unknown) => Number.isSafeInteger(v) && Number(v) >= 0
const text = (v: unknown) => typeof v === 'string' && v.length > 0
const times = (v: any) => {
  check(v && ['created','updated','started','stopped'].every(k => natural(v[k])))
  return {created:v.created,updated:v.updated,started:v.started,stopped:v.stopped}
}

/** Provider 548a6e46 normal-reader DTOs. Never follow a response URL or infer missing stored PR evidence. */
export function nativeCurrentCiReader(api: Api): CurrentCiReader {
  return async (target, policy): Promise<CurrentCiEvidence> => {
    try {
      const started = Date.now()
      validateWorkflowPolicy(policy.repos[target.repo])
      check(/^[A-Za-z0-9_][A-Za-z0-9_.-]*\/[A-Za-z0-9_][A-Za-z0-9_.-]*$/.test(target.repo)
        && positive(target.pr) && /^[a-f0-9]{40}$/.test(target.head))
      const bound = policy.max_pages * policy.page_size
      check(positive(policy.max_pages) && positive(policy.page_size) && positive(bound)
        && positive(policy.ci_evidence_max_age_ms) && policy.ci_evidence_max_age_ms <= 2147483647)
      const get = async (path: string) => {
        check(Date.now() - started <= policy.ci_evidence_max_age_ms)
        const body = await api('GET',path)
        check(Date.now() - started <= policy.ci_evidence_max_age_ms)
        return body
      }
      const root = `/repos/${target.repo.split('/').map(encodeURIComponent).join('/')}`
      const repo = await get(root), pr = await get(`${root}/pulls/${target.pr}`)
      check(positive(repo?.id) && repo.full_name === target.repo && pr?.number === target.pr
        && pr.head?.sha === target.head && positive(pr.head.repo_id) && pr.head.repo?.id === pr.head.repo_id
        && /^[A-Za-z0-9_][A-Za-z0-9_.-]*\/[A-Za-z0-9_][A-Za-z0-9_.-]*$/.test(pr.head.repo.full_name ?? '')
        && text(pr.head.ref) && text(pr.base?.ref) && pr.base.repo_id === repo.id
        && pr.base.repo?.id === repo.id && pr.base.repo.full_name === repo.full_name)
      const ref = `refs/pull/${pr.number}/head`, raw: any[] = [], ids = new Set<number>()
      let total: number | undefined
      for (let page=1; page<=policy.max_pages; page++) {
        const body = await get(`${root}/actions/runs?head_sha=${encodeURIComponent(target.head)}&ref=${encodeURIComponent(ref)}&limit=${policy.page_size}&page=${page}`)
        check(natural(body?.total_count) && body.total_count <= bound && Array.isArray(body.workflow_runs)
          && (total === undefined || body.total_count === total))
        total = body.total_count
        for (const run of body.workflow_runs) {
          check(positive(run?.id) && !ids.has(run.id)); ids.add(run.id); raw.push(run)
        }
        check(raw.length <= total!)
        if (raw.length === total) break
        check(body.workflow_runs.length > 0)
      }
      check(total !== undefined && total > 0 && raw.length === total)
      const collect = workflowCollector(get,root,repo.full_name,repo.id,target.head)
      check(new Set(raw.map(r=>r.workflow_id)).size === Object.keys(policy.repos[target.repo].ci_workflows).length
        && raw.every(r=>Object.hasOwn(policy.repos[target.repo].ci_workflows,r.workflow_id)))
      const runs: CurrentCiEvidence['runs'] = [], jobIds = new Set<number>()
      for (const run of raw) {
        const p = run.pull_request
        check(positive(run.index_in_repo) && run.repo_id === repo.id && run.ref === ref && run.commit_sha === pr.head.sha
          && p?.number === pr.number && p.head_repo_id === pr.head.repo_id && p.head_ref === pr.head.ref
          && p.head_sha === pr.head.sha && p.base_ref === pr.base.ref
          && text(run.event) && text(run.trigger_event) && text(run.workflow_id) && typeof run.status === 'string'
          && run.pretty_ref === `#${pr.number}`)
        const body = await get(`${root}/actions/runs/${run.id}/jobs`)
        check(natural(body?.total_count) && body.total_count <= bound && Array.isArray(body.workflow_jobs)
          && body.workflow_jobs.length === body.total_count)
        const jobs = body.workflow_jobs.map((j: any) => {
          check(positive(j?.id) && !jobIds.has(j.id) && j.run_id === run.id && j.commit_sha === run.commit_sha
            && natural(j.attempt) && natural(j.task_id) && text(j.job_id) && text(j.name) && typeof j.status === 'string')
          jobIds.add(j.id)
          return {...times(j),id:j.id,run_id:j.run_id,head:j.commit_sha,attempt:j.attempt,name:j.name,job_id:j.job_id,task_id:j.task_id,status:j.status}
        })
        runs.push({...times(run),id:run.id,run_number:run.index_in_repo,repository:repo.full_name,pr:p.number,
          source_ref:run.ref,source_repository:pr.head.repo.full_name,source_branch:p.head_ref,base_ref:p.base_ref,
          head:run.commit_sha,event:run.event,trigger_event:run.trigger_event,branch:run.pretty_ref,workflow:run.workflow_id,
          workflow_source:await collect(run.workflow_id,policy.repos[target.repo].ci_workflows[run.workflow_id]),status:run.status,complete:true,total_count:body.total_count,jobs})
      }
      // Raw webhook events remain independent from YAML triggers, including across runs.
      const first = runs[0]
      check(runs.every(r => ['pull_request','pull_request_sync'].includes(r.event) && r.trigger_event === 'pull_request'))
      check(Date.now() >= started && Date.now() - started <= policy.ci_evidence_max_age_ms)
      return {schema:'alloyium.current-ci.v2',provenance:'forgejo-native-actions-v1',complete:true,total_count:total!,
        repository:first.repository,pr:first.pr,head:first.head,source_ref:first.source_ref,source_repository:first.source_repository,
        source_branch:first.source_branch,base_ref:first.base_ref,event:'pull_request',observed_at:new Date().toISOString(),runs}
    } catch {throw Error('ci_current_provider_refused')}
  }
}
