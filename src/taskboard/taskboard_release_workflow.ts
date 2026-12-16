import {createHash} from 'node:crypto'
import type {RepoFlowPolicy} from './taskboard_release_flow.ts'
export type ApprovedFile = {path:string; blob_sha:string; sha256:string}
export type ApprovedWorkflow = ApprovedFile & {execution:'candidate-head-unconditional-v1'; files:ApprovedFile[]}
export type WorkflowSource = ApprovedWorkflow & {kind:'forgejo-contents-at-head-v1'; repository:string; repository_id:number; commit:string; directory:'.forgejo/workflows'|'.gitea/workflows'|'.github/workflows'; size:number; files:(ApprovedFile & {size:number})[]}
const check = (v:unknown) => {if (!v) throw Error('ci_workflow_invalid')}
export const relativePath = (v:unknown): v is string => typeof v === 'string' && !/[\\\0?#]/.test(v) && v.split('/').every(p => p.length > 0 && p !== '.' && p !== '..')
const directories = ['.forgejo/workflows','.gitea/workflows','.github/workflows'] as const
const exactKeys = (v:any, keys:string[]) => v && Object.keys(v).length === keys.length && Object.keys(v).every(k=>keys.includes(k))
const fileValid = (v:any) => v && relativePath(v.path) && /^[a-f0-9]{40}$/.test(v.blob_sha) && /^[a-f0-9]{64}$/.test(v.sha256)
export function validateWorkflowPolicy(p:RepoFlowPolicy): void {
  check(p && Array.isArray(p.ci_jobs) && p.ci_jobs.length > 0 && new Set(p.ci_jobs).size === p.ci_jobs.length)
  check(p.ci_jobs.every(k => relativePath(k) && k.includes('/')))
  check(p.ci_workflows && typeof p.ci_workflows === 'object' && !Array.isArray(p.ci_workflows))
  const required = new Set(p.ci_jobs.map(k => k.slice(0,k.lastIndexOf('/')))), paths = new Set<string>()
  check(Object.keys(p.ci_workflows).length === required.size)
  for (const [key,w] of Object.entries(p.ci_workflows)) {
    check(relativePath(key) && required.has(key) && fileValid(w) && exactKeys(w,['path','blob_sha','sha256','execution','files']) && directories.some(d => w.path === `${d}/${key}`)
      && w.execution === 'candidate-head-unconditional-v1' && Array.isArray(w.files) && w.files.length <= 32)
    const local = new Set([w.path])
    check(!paths.has(w.path)); paths.add(w.path)
    for (const f of w.files) {check(fileValid(f) && exactKeys(f,['path','blob_sha','sha256']) && !local.has(f.path)); local.add(f.path)}
  }
  // Shared scripts may be deduplicated only when their signed pins agree.
  const pins = new Map<string,string>()
  for (const w of Object.values(p.ci_workflows)) for (const f of [w,...w.files]) {
    const pin = `${f.blob_sha}/${f.sha256}`; check(!pins.has(f.path) || pins.get(f.path) === pin); pins.set(f.path,pin)
  }
  for (const path of pins.keys()) {
    const parts=path.split('/')
    for (let i=1;i<parts.length;i++) check(!pins.has(parts.slice(0,i).join('/')))
  }
}
export function sourceIdentity(s:WorkflowSource): unknown[] {
  return [s.kind,s.repository,s.repository_id,s.commit,s.directory,s.path,s.blob_sha,s.sha256,s.size,s.execution,
    s.files.map(f=>[f.path,f.blob_sha,f.sha256,f.size]).sort((a,b)=>String(a[0]).localeCompare(String(b[0])))]
}
export function validateWorkflowSource(s:WorkflowSource, w:ApprovedWorkflow, repo:string, repoId:number, head:string): void {
  check(s && exactKeys(s,['kind','repository','repository_id','commit','directory','path','blob_sha','sha256','size','execution','files']) && s.kind === 'forgejo-contents-at-head-v1' && s.repository === repo && s.repository_id === repoId
    && Number.isSafeInteger(repoId) && repoId > 0 && s.commit === head && /^[a-f0-9]{40}$/.test(head)
    && directories.includes(s.directory) && s.path.startsWith(s.directory+'/')
    && s.path === w.path && s.execution === w.execution && s.blob_sha === w.blob_sha && s.sha256 === w.sha256)
  check(Number.isSafeInteger(s.size) && s.size >= 0 && s.size <= 1048576 && Array.isArray(s.files) && s.files.length === w.files.length)
  const seen = new Set<string>()
  for (const f of s.files) {
    const pin = w.files.find(p=>p.path === f.path)
    check(pin && exactKeys(f,['path','blob_sha','sha256','size']) && !seen.has(f.path) && f.blob_sha === pin.blob_sha && f.sha256 === pin.sha256 && Number.isSafeInteger(f.size) && f.size >= 0 && f.size <= 1048576)
    seen.add(f.path)
  }
}
/** One observation owns this cache. No bytes leave the verifier. */
export function workflowCollector(get:(path:string)=>Promise<any>, root:string, repo:string, repoId:number, head:string) {
  let requests=0, entries=0, bytes=0
  const countedListings = new Set<string>()
  const cache = new Map<string,any>(), verified = new Map<string,ApprovedFile & {size:number}>()
  const contents = async (path:string) => {
    if (!cache.has(path)) {
      check(++requests <= 64)
      cache.set(path, await get(`${root}/contents${path ? '/'+path.split('/').map(encodeURIComponent).join('/') : ''}?ref=${head}`))
    }
    return cache.get(path)
  }
  const listing = async (path:string) => {
    const dto = await contents(path)
    check(Array.isArray(dto))
    // Count a listing once even when several paths traverse it.
    if (!countedListings.has(path)) {entries += dto.length; check(entries <= 4096); countedListings.add(path)}
    const seen = new Set<string>()
    for (const f of dto) {
      check(f && relativePath(f.path) && f.path.startsWith(path ? path+'/' : '') && !f.path.slice(path ? path.length+1 : 0).includes('/')
        && !seen.has(f.path) && ['file','dir','symlink','submodule'].includes(f.type)); seen.add(f.path)
    }
    return dto
  }
  const entry = async (path:string) => {
    check(relativePath(path))
    const parts=path.split('/'); let parent=''
    for (let i=0;i<parts.length;i++) {
      const next = parent ? `${parent}/${parts[i]}` : parts[i]
      const row = (await listing(parent)).find((f:any)=>f.path === next)
      if (!row) return undefined
      if (i === parts.length-1) return row
      check(row.type === 'dir'); parent=next
    }
  }
  let selected:typeof directories[number]|undefined
  const directory = async () => {
    if (selected) return selected
    for (const d of directories) {const e=await entry(d); if(e) {check(e.type === 'dir'); await listing(d); selected=d; return d}}
    throw Error('ci_workflow_directory_absent')
  }
  const file = async (pin:ApprovedFile) => {
    if (verified.has(pin.path)) return verified.get(pin.path)!
    const e=await entry(pin.path); check(e?.type === 'file')
    const f=await contents(pin.path)
    check(f?.path === pin.path && f.type === 'file' && f.encoding === 'base64' && Number.isSafeInteger(f.size)
      && f.size >= 0 && f.size <= 1048576 && typeof f.content === 'string' && f.content.length <= 4*Math.ceil(1048576/3)
      && /^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/]{2}==|[A-Za-z0-9+/]{3}=)?$/.test(f.content))
    const data=Buffer.from(f.content,'base64'); check(data.toString('base64') === f.content && data.length === f.size)
    bytes+=data.length; check(bytes <= 4194304)
    const sha256=createHash('sha256').update(data).digest('hex')
    const blob=createHash('sha1').update(`blob ${data.length}\0`).update(data).digest('hex')
    check(blob === f.sha && blob === pin.blob_sha && sha256 === pin.sha256)
    const result={path:f.path,blob_sha:blob,sha256,size:f.size}; verified.set(pin.path,result); return result
  }
  return async (key:string,w:ApprovedWorkflow):Promise<WorkflowSource> => {
    const d=await directory(); check(w.path === `${d}/${key}`)
    const workflow=await file(w), files=[]
    for (const pin of w.files) files.push(await file(pin))
    files.sort((a,b)=>a.path.localeCompare(b.path))
    return {...workflow,kind:'forgejo-contents-at-head-v1',repository:repo,repository_id:repoId,commit:head,directory:d,execution:w.execution,files}
  }
}
