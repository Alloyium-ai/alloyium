import {execFile} from 'node:child_process'
import {promisify} from 'node:util'
import {lstatSync,readFileSync,mkdirSync} from 'node:fs'
import {createHash} from 'node:crypto'
import {join,isAbsolute} from 'node:path'
import type {ReleaseTarget} from './taskboard_release_flow.ts'
const execute = promisify(execFile)
export type BaseProof = {mode:'ancestor'|'equal-merge-tree'; base:string; head:string; tree?:string}
export type GitProofRun = (args:string[])=>Promise<{code:number;stdout:string}>
/** Exact trees provide the reference script's safe alternative to base ancestry. */
export async function proveMergeBase(target: ReleaseTarget, base:string, run:GitProofRun): Promise<BaseProof> {
  if (!/^[a-f0-9]{40}$/.test(base) || !/^[a-f0-9]{40}$/.test(target.head)) throw Error('base_proof_sha_invalid')
  const ancestry=await run(['merge-base','--is-ancestor',base,target.head])
  if(ancestry.code===0)return {mode:'ancestor',base,head:target.head}
  if(ancestry.code!==1)throw Error('base_proof_unknown')
  const merged=await run(['merge-tree','--write-tree',base,target.head])
  if(merged.code!==0)throw Error('merge_tree_conflict')
  const tree=merged.stdout.trim().split('\n')[0],headTree=await run(['rev-parse',`${target.head}^{tree}`])
  if(headTree.code!==0 || !/^[a-f0-9]{40}$/.test(tree) || tree!==headTree.stdout.trim()) throw Error('merge_tree_not_reviewed')
  return {mode:'equal-merge-tree',base,head:target.head,tree}
}
/** The host keeps the cache and credential; neither enters a worker job. */
export function hostMergeProof(env:Record<string,string|undefined>): (target:ReleaseTarget,base:string,actor:string)=>Promise<BaseProof> {
 return async(target,base,actor)=>{
  const root=env.TASKBOARD_DISPATCH_MERGE_CACHE_DIR,file=env.FORGEJO_ORCHESTRATOR_TOKEN_PATH,origin=env.FORGEJO_URL?.replace(/\/+$/,'')
  if(!root || !isAbsolute(root) || !file || !origin)throw Error('merge_proof_configuration_required')
  let service:URL
  try{service=new URL(origin)}catch{throw Error('merge_origin_invalid')}
  if(!['http:','https:'].includes(service.protocol)||service.username||service.password||service.search||service.hash)throw Error('merge_origin_invalid')
  if(!/^[A-Za-z0-9_][A-Za-z0-9_.-]*\/[A-Za-z0-9_][A-Za-z0-9_.-]*$/.test(target.repo))throw Error('merge_proof_repo_invalid')
  const info=lstatSync(file)
  if(!info.isFile() || info.isSymbolicLink() || (info.mode&0o777)!==0o600 || info.uid!==process.getuid?.())throw Error('merge_credential_custody_invalid')
  const token=readFileSync(file,'utf8').trim()
  if(!token)throw Error('merge_credential_empty')
  const timeout=Number(env.TASKBOARD_DISPATCH_MERGE_GIT_TIMEOUT_MS??120000)
  if(!Number.isSafeInteger(timeout)||timeout<=0||timeout>2147483647)throw Error('merge_git_timeout_invalid')
  const maxBytes=Number(env.TASKBOARD_DISPATCH_MERGE_GIT_MAX_BYTES??1048576)
  if(!Number.isSafeInteger(maxBytes)||maxBytes<=0)throw Error('merge_git_buffer_invalid')
  mkdirSync(root,{recursive:true,mode:0o700})
  const cache=join(root,createHash('sha256').update(target.repo).digest('hex'))
  mkdirSync(cache,{recursive:true,mode:0o700})
  for (const directory of [root,cache]) {const st=lstatSync(directory); if(!st.isDirectory() || st.isSymbolicLink() || st.uid!==process.getuid?.() || (st.mode&0o077)!==0)throw Error('merge_cache_custody_invalid')}
  const childEnv={...process.env}
  for(const key of Object.keys(childEnv))if(key.startsWith('GIT_'))delete childEnv[key]
  Object.assign(childEnv,{GIT_CONFIG_NOSYSTEM:'1',GIT_CONFIG_GLOBAL:'/dev/null',GIT_TERMINAL_PROMPT:'0',GIT_CONFIG_COUNT:'3',
   GIT_CONFIG_KEY_0:'http.extraHeader',GIT_CONFIG_VALUE_0:`Authorization: Basic ${Buffer.from(`${actor}:${token}`).toString('base64')}`,
   GIT_CONFIG_KEY_1:'http.followRedirects',GIT_CONFIG_VALUE_1:'false',GIT_CONFIG_KEY_2:'core.hooksPath',GIT_CONFIG_VALUE_2:'/dev/null'})
  const run:GitProofRun=async args=>{
   try{const result=await execute('git',['--git-dir',cache,...args],{env:childEnv,timeout,maxBuffer:maxBytes});return {code:0,stdout:result.stdout}}
   catch(error:any){if(error.code===1)return {code:1,stdout:String(error.stdout??'')};throw Error('merge_git_failure')}
  }
  await run(['init','--bare',cache])
  const fetched=await run(['fetch','--no-tags',`${origin}/${target.repo}.git`,base,target.head])
  if(fetched.code!==0)throw Error('merge_git_fetch_failed')
  return proveMergeBase(target,base,run)
 }
}
