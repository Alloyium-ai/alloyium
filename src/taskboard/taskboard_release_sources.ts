import {bindDirectRequester, type RuntimeConfigResolver} from '../runtime/runtime_config_plane.ts'
import {assertReleasePr, currentGreenJobs, listAll, listAllCursors, type Api, type CurrentCiReader, type ReleasePolicy, type ReleaseTarget} from './taskboard_release_flow.ts'

/** Provider C has a source contract; its runtime deployment remains absent.
 * Keep this boundary explicit. Historical tasks and owner routes cannot replace it.
 * A provider adapter must supply complete native run/job/task/attempt bindings.
 */
export function unconfiguredCurrentCiReader(): CurrentCiReader {
  return async () => {throw Error('ci_current_provider_unconfigured')}
}
export type IntakeBinding = {task: number; author_agent: string; author_login: string}
export type IntakeIO = {
  resolver: Pick<RuntimeConfigResolver,'config'>; agentId: string; api: Api; readCurrentCi: CurrentCiReader;
  request(target: ReleaseTarget, binding: IntakeBinding, policy: ReleasePolicy): Promise<boolean>;
  alert(message: string): Promise<void>;
}
/** Poll only configured repositories. PR text never grants task or author custody. */
export async function discoverReleasePrs(io: IntakeIO, policy: ReleasePolicy): Promise<void> {
  for (const repo of Object.keys(policy.repos)) {
    try {
      const prs = await listAll(io.api, `/repos/${repo}/pulls?state=open`, policy)
      for (const candidate of prs) {
        try {
          if (candidate.state !== 'open' || !candidate.base?.ref?.startsWith('release-')) continue
          const pr = await io.api('GET', `/repos/${repo}/pulls/${candidate.number}`)
          const route = await io.resolver.config({requester:bindDirectRequester(io.agentId), key:'release.intake', target:`repo:${repo}:branch:${pr.head?.ref}`})
          if (route.found !== true || route.stale !== false || route.fallback !== false || route.wildcard_match !== false || route.migration_mode !== 'store') throw Error('release_intake_unconfigured')
          const binding = route.value as IntakeBinding
          if (!binding || !Number.isSafeInteger(binding.task) || binding.task < 1 || !/^[a-z0-9-]+$/.test(binding.author_agent)
            || binding.author_login !== pr.user?.login || binding.author_login === policy.actor
            || [...policy.reviewers.code,...policy.reviewers.security].includes(binding.author_login)) throw Error('release_intake_author_invalid')
          const author = await io.resolver.config({requester:bindDirectRequester(io.agentId),key:'release.author',target:`repo:${repo}:branch:${pr.head?.ref}`})
          if (author.found !== true || author.stale !== false || author.fallback !== false || author.wildcard_match !== false || author.migration_mode !== 'store' || author.value !== binding.author_agent) throw Error('release_intake_custody_invalid')
          if (pr.number !== candidate.number) throw Error('release_intake_binding_invalid')
          const target = {task:binding.task, repo, pr:pr.number, head:pr.head?.sha, requested_at:Date.now()}
          if (!Number.isSafeInteger(target.pr) || target.pr < 1 || !/^[a-f0-9]{40}$/.test(target.head ?? '')) throw Error('release_intake_binding_invalid')
          assertReleasePr(pr,target)
          const branch = await io.api('GET',`/repos/${repo}/branches/${encodeURIComponent(pr.base.ref)}`)
          if (branch.protected !== true) throw Error('base_not_protected')
          const tasks = await listAll(io.api,`/repos/${repo}/actions/tasks`,policy,'workflow_runs')
          await currentGreenJobs(io.readCurrentCi,target,policy,tasks,pr)
          const fresh = await io.api('GET',`/repos/${repo}/pulls/${target.pr}`)
          assertReleasePr(fresh,target)
          if (fresh.head.repo?.full_name !== pr.head.repo?.full_name || fresh.head.ref !== pr.head.ref || fresh.user?.login !== binding.author_login || fresh.base.ref !== pr.base.ref) throw Error('release_intake_binding_changed')
          if (!await io.request(target,binding,policy)) throw Error('release_intake_producer_refused')
          // The taskboard producer emits canonical review events. Do not forge them here.
        } catch {await io.alert(`release_intake_refused:${repo}:${Number.isSafeInteger(candidate.number) ? candidate.number : 'unknown'}`)}
      }
    } catch {await io.alert(`release_intake_inventory_unavailable:${repo}`)}
  }
}

/** Use the taskboard producer's existing request endpoint and conflict recovery.
 * It freezes PR/head itself. The caller cannot write a claimed commit into a request.
 */
export async function requestReleaseReviews(api: Api, target: ReleaseTarget, binding: Pick<IntakeBinding,'task'>, policy: ReleasePolicy): Promise<boolean> {
  const task = await api('GET',`/api/tasks/${target.task}`)
  const ref = /\/([A-Za-z0-9_.-]+)\/([A-Za-z0-9_.-]+)\/pulls?\/(\d+)(?:$|[?#\s])/.exec(task.source_ref ?? '')
  if (binding.task !== target.task || task.id !== target.task || !ref || `${ref[1]}/${ref[2]}` !== target.repo || Number(ref[3]) !== target.pr
    || task.latest_commit_sha !== target.head || !['In Progress','Review'].includes(task.status)) return false
  const path = `/api/v2/tasks/${target.task}/review-requests`
  const rows = () => listAllCursors(api,path,policy)
  const matches = (items: any[], role: string) => items.filter(r => r.role_key === role).sort((a,b)=>b.id-a.id)[0]
  const valid = (r: any, role: string) => r && r.task_id === target.task && r.role_key === role
    && r.commit_sha === target.head && `${r.repo_owner}/${r.repo_name}` === target.repo && r.pr_number === target.pr
    && ['active','satisfied'].includes(r.status)
  // The newest request is the current role cycle. Never revive an older satisfied cycle.
  let inventory = await rows()
  for (const role of ['code-reviewer','security-auditor']) {
    const latest = matches(inventory,role)
    if (latest && latest.commit_sha === target.head) {
      if (valid(latest,role)) continue
      if (latest.status !== 'pending' || !valid({...latest,status:'active'},role)) return false
      // Pending identities have no canonical dispatch event until producer activation.
    }
    try {await api('POST',path,{role_key:role})} catch { // A producer conflict can mean an existing request.
      inventory = await rows()
      if (!valid(matches(inventory,role),role)) return false
    }
    inventory = await rows()
    if (!valid(matches(inventory,role),role)) return false
  }
  return ['code-reviewer','security-auditor'].every(role=>valid(matches(inventory,role),role))
}
