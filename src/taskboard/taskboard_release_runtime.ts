import { lstatSync, readFileSync } from 'node:fs'
import { createHash } from 'node:crypto'
import { gatedReleaseMerge, decisiveReviews, listAll, readReleasePolicy, stallReason, type CurrentCiReader, type Api, type ReleaseTarget, type ReleasePolicy, currentGreenJobs } from './taskboard_release_flow.ts'
import type { RuntimeConfigResolver } from '../runtime/runtime_config_plane.ts'
import { TASKBOARD_EVENT_SCHEMA, type TaskboardEventEnvelope } from './taskboard_event_core.ts'

type Redis = {send(command: string,args: any[]): Promise<any>}
export type CarrierFlowAdapter = {sweep():Promise<void>;reconcile(target:ReleaseTarget,pr:any,policy:ReleasePolicy):Promise<'unselected'|'handled'|'adopted'>}
export type FlowIO = {carrier?:CarrierFlowAdapter;readCurrentCi?: CurrentCiReader; discover?(policy: ReleasePolicy): Promise<void>; redis: Redis; resolver: RuntimeConfigResolver; agentId: string; api: Api; alert(message: string): Promise<void>; fix(target: ReleaseTarget, pr: any, review: any): Promise<boolean>; taskboardReady(target: ReleaseTarget, policy: ReleasePolicy): Promise<boolean>; renew(target: ReleaseTarget, head: string, policy: ReleasePolicy): Promise<boolean>; proveBase: (target:ReleaseTarget,base:string,actor:string)=>Promise<import('./taskboard_merge_proof.ts').BaseProof>}
const PREFIX = 'taskboard:release-flow:v1:'
const fingerprint = (value: unknown) => createHash('sha256').update(JSON.stringify(value)).digest('hex')

/** Targets come from immutable review events, never from worker completion text. */
export function releaseTarget(event: TaskboardEventEnvelope): ReleaseTarget | null {
  const r = (event.payload as any)?.review_request
  if (event.schema !== TASKBOARD_EVENT_SCHEMA || event.event_type !== 'task.review_requested' || !r || !Number.isSafeInteger(event.scope.task_id)
    || !/^[A-Za-z0-9_][A-Za-z0-9_.-]*$/.test(r.repo_owner ?? '') || !/^[A-Za-z0-9_][A-Za-z0-9_.-]*$/.test(r.repo_name ?? '')
    || !Number.isSafeInteger(r.pr_number) || r.pr_number < 1 || !/^[a-f0-9]{40}$/.test(r.commit_sha ?? '')) return null
  const requested = Date.parse(event.occurred_at)
  if (!Number.isFinite(requested)) return null
  return {task: event.scope.task_id!, repo: `${r.repo_owner}/${r.repo_name}`, pr: r.pr_number, head: r.commit_sha, requested_at: requested}
}
export class TaskboardReleaseRuntime {
  private sweeping = false
  constructor(private io: FlowIO) {}
  async track(event: TaskboardEventEnvelope): Promise<void> {
    const target = releaseTarget(event)
    if (!target) return
    // One field per task/head preserves the first request time across CR and SA events.
    await this.io.redis.send('HSETNX',[`${PREFIX}targets`,fingerprint([target.task,target.head]),JSON.stringify(target)])
  }
  async sweep(): Promise<void> {
    if (this.sweeping) return
    this.sweeping = true
    try {
      const policy = await readReleasePolicy(this.io.resolver,this.io.agentId)
      try {await this.io.carrier?.sweep()}
      catch {
        try {await this.io.alert('carrier_sweep_unavailable')}
        catch {} // Alert transport must not stop independent release targets. The next sweep retries.
      }
      await this.io.discover?.(policy)
      const raw = await this.io.redis.send('HVALS',[`${PREFIX}targets`])
      for (const value of raw ?? []) {
        let target: ReleaseTarget
        try {target = JSON.parse(value)} catch {try {await this.io.alert('release_target_invalid')} catch {} continue}
        if (!policy.repos[target.repo]) continue
        try {await this.reconcile(target,policy)} catch (e) {
          try {await this.notice(target,e instanceof Error ? e.message : 'release_state_unknown')}
          catch {} // Unmarked notice debt retries later; other targets remain independent.
        }
      }
    } catch {await this.io.alert('release_policy_or_store_unavailable')}
    finally {this.sweeping = false}
  }
  private async notice(target: ReleaseTarget, reason: string): Promise<void> {
    const key = `${PREFIX}notice:${fingerprint([target,reason.split(';')[0]])}`
    if (await this.io.redis.send('GET',[key])) return
    await this.io.alert(`Task ${target.task}, ${target.repo} PR ${target.pr}, head ${target.head}: ${reason}`)
    await this.io.redis.send('SET',[key,'1'])
  }
  private async retire(target: ReleaseTarget): Promise<void> {
    await this.io.redis.send('HDEL',[`${PREFIX}targets`,fingerprint([target.task,target.head])])
  }
  private async reconcile(target: ReleaseTarget, policy: ReleasePolicy): Promise<void> {
    const key = `${PREFIX}done:${fingerprint(target)}`
    if (await this.io.redis.send('GET',[key])) {await this.retire(target); return}
    const root = `/repos/${target.repo}`, pr = await this.io.api('GET',`${root}/pulls/${target.pr}`)
    if (pr.merged === true) {
      const intent = await this.io.redis.send('GET',[`${key}:intent`])
      if (intent) {
        const record = JSON.parse(intent)
        if (record.head !== pr.head?.sha || pr.merged_by?.login !== record.executor || !pr.merge_commit_sha) throw Error('merge_recovery_unknown')
        const branch = await this.io.api('GET',`${root}/branches/${encodeURIComponent(pr.base.ref)}`)
        if (pr.base.ref !== record.base_ref || branch.commit?.id !== pr.merge_commit_sha) throw Error('merge_recovery_base_unknown')
        await this.io.api('POST',`${root}/issues/${target.pr}/comments`,{body:`Merge record\n\n${JSON.stringify({...record,actor:pr.merged_by.login,merge_sha:pr.merge_commit_sha})}`})
      }
      await this.io.redis.send('SET',[key,'terminal']); await this.retire(target); return
    }
    if (pr.state === 'closed') {await this.io.redis.send('SET',[key,'terminal']); await this.retire(target); return}
    if (this.io.carrier) {
      const mode = await this.io.carrier.reconcile(target,pr,policy)
      if (mode === 'handled') {
        if (!/^[a-f0-9]{40}$/.test(pr.head?.sha ?? '')) throw Error('carrier_current_head_unknown')
        const current={...target,head:pr.head.sha}
        const reviews=await listAll(this.io.api,`${root}/pulls/${target.pr}/reviews`,policy)
        await this.observe(current,policy,pr,reviews)
        // Pending typed producer handoff cannot use the generic task/review renewal adapter.
        return
      }
      if (mode === 'adopted' && pr.head?.sha !== target.head) {await this.retire(target); return}
    }
    if (pr.head?.sha !== target.head) {
      if (!/^[a-f0-9]{40}$/.test(pr.head?.sha ?? '')) throw Error('new_review_head_unknown')
      const tasks = await listAll(this.io.api,`${root}/actions/tasks`,policy,'workflow_runs')
      await currentGreenJobs(this.io.readCurrentCi,{...target,head:pr.head.sha},policy,tasks,pr)
      if (!await this.io.renew(target,pr.head.sha,policy)) {await this.notice(target,'taskboard_review_renewal_unavailable'); return}
      await this.io.redis.send('SET',[key,'renewed']); await this.retire(target); return
    }
    const reviews = await listAll(this.io.api,`${root}/pulls/${target.pr}/reviews`,policy)
    const changes = decisiveReviews(reviews).filter(r => r.commit_id === target.head && r.state === 'REQUEST_CHANGES' && !r.dismissed)
    if (changes.length) {
      if (changes.some(r => ![...policy.reviewers.code,...policy.reviewers.security].includes(r.user?.login))) {await this.notice(target,'change_reviewer_unknown'); return}
      const latest = changes.sort((a,b) => b.id-a.id)[0], fixKey = `${PREFIX}fix:${fingerprint([target.task,target.head,latest.id])}`
      if (!(await this.io.redis.send('GET',[fixKey]))) {
        const rounds = Number(await this.io.redis.send('GET',[`${PREFIX}rounds:${target.task}`]) ?? 0)
        if (rounds >= policy.fix_round_limit) {await this.notice(target,`fix_round_limit; elapsed_hours=${((Date.now()-target.requested_at)/3600000).toFixed(1)}`); return}
        if (!await this.io.fix(target,pr,latest)) {await this.notice(target,'fix_author_unavailable'); return}
        await this.io.redis.send('SET',[fixKey,'sent'])
        await this.io.redis.send('INCR',[`${PREFIX}rounds:${target.task}`])
      }
      return
    }
    const green=await this.observe(target,policy,pr,reviews)
    if (!green || !policy.repos[target.repo].auto_merge) return
    if (!await this.io.taskboardReady(target,policy)) return
    // The host owner runs one dispatcher. Head CAS also rejects concurrent merge submissions.
    const record = await gatedReleaseMerge(target,policy,this.io.api, async record => {await this.io.redis.send('SET',[`${key}:intent`,JSON.stringify(record)])},this.io.proveBase,this.io.readCurrentCi,() => this.io.taskboardReady(target,policy))
    await this.io.redis.send('SET',[key,JSON.stringify(record)])
    await this.retire(target)
  }

  /** CI and stall observation continue while a selected carrier owns repair and producer handoff. */
  private async observe(target:ReleaseTarget,policy:ReleasePolicy,pr:any,reviews:any[]):Promise<boolean>{
    const tasks = await listAll(this.io.api,`/repos/${target.repo}/actions/tasks`,policy,'workflow_runs')
    let green = false
    try {await currentGreenJobs(this.io.readCurrentCi,target,policy,tasks,pr); green = true} catch {await this.notice(target,'ci_current_evidence_unavailable')}
    const greenKey = `${PREFIX}green:${fingerprint(target)}`
    if (green) await this.io.redis.send('SET',[greenKey,String(Date.now()),'NX'])
    else await this.io.redis.send('DEL',[greenKey])
    const since = await this.io.redis.send('GET',[greenKey])
    const reason = stallReason(Date.now(),target,green && since ? Number(since) : null,reviews.some(r => r.commit_id === target.head),policy)
    if (reason) await this.notice(target,reason)
    return green
  }

}

/** Open only the separate host merge credential. A developer token is never a fallback. */
export function orchestratorApi(env: Record<string,string|undefined>, fetchImpl: typeof fetch = fetch): Api {
  return async (method,path,body) => {
    const file = env.FORGEJO_ORCHESTRATOR_TOKEN_PATH, base = env.FORGEJO_URL?.replace(/\/+$/,'')
    if (!file || !base) throw Error('merge_credential_unavailable')
    const info = lstatSync(file)
    if (!info.isFile() || info.isSymbolicLink() || (info.mode & 0o777) !== 0o600 || info.uid !== process.getuid?.()) throw Error('merge_credential_custody_invalid')
    const token = readFileSync(file,'utf8').trim()
    if (!token) throw Error('merge_credential_empty')
    const timeout = Number(env.TASKBOARD_DISPATCH_HTTP_TIMEOUT_MS ?? 30000)
    if (!Number.isSafeInteger(timeout) || timeout <= 0 || timeout > 2147483647) throw Error('merge_timeout_invalid')
    const origin = new URL(base)
    if (!['http:','https:'].includes(origin.protocol) || origin.username || origin.password || origin.search || origin.hash
      || origin.pathname !== '/' || !path.startsWith('/') || path.startsWith('//') || path.includes('\\')) throw Error('merge_origin_invalid')
    const maxBytes = Number(env.TASKBOARD_DISPATCH_HTTP_MAX_RESPONSE_BYTES ?? 8388608)
    if (!Number.isSafeInteger(maxBytes) || maxBytes <= 0) throw Error('merge_response_bound_invalid')
    const response = await fetchImpl(`${origin.origin}/api/v1${path}`,{method,redirect:'error',headers:{Authorization:`token ${token}`,'Content-Type':'application/json'},body:body === undefined ? undefined : JSON.stringify(body),signal:AbortSignal.timeout(timeout)})
    if (!response.ok) throw Error(`merge_api_http_${response.status}`)
    const reader = response.body?.getReader(), chunks: Uint8Array[] = []
    let size = 0
    if (reader) {
      try {
        while (true) {
          const {done,value} = await reader.read()
          if (done) break
          size += value.byteLength
          if (size > maxBytes) throw Error('merge_response_too_large')
          chunks.push(value)
        }
      } catch (error) {await reader.cancel().catch(() => {}); throw error}
      finally {reader.releaseLock()}
    }
    const bytes = new Uint8Array(size)
    let offset = 0
    for (const chunk of chunks) {bytes.set(chunk,offset); offset += chunk.byteLength}
    const text = new TextDecoder('utf-8',{fatal:true}).decode(bytes)
    return text.trim() ? JSON.parse(text) : null
  }
}
