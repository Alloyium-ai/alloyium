import {toolReply} from './taskboard_author_fix.ts'
export type ReviewAdmission = {kind:'accepted'|'unavailable'|'unknown'; reason?:string}
export async function readReviewAdmission(input:{channel:{callTool(name:string,args:any):Promise<any>}; target:string; jobId:string; thread:string; messageId?:string; timeoutMs:number; replay(body:string,attrs:Record<string,unknown>):Promise<unknown>}):Promise<ReviewAdmission>{
 if(!input.messageId)return {kind:'unknown'}
 const reply=toolReply(await input.channel.callTool('a2a-inbox-messages',{action:'wait',from:input.target,job_id:input.jobId,timeout_ms:input.timeoutMs,limit:20}))
 if(reply?.ok!==true||!Array.isArray(reply.messages))return {kind:'unknown'}
 let unavailable:string|undefined,accepted=false
 for(const message of reply.messages){
  if(message.type!=='reply'||message.from!==input.target||message.corr!==input.messageId||(message.thread!=null&&message.thread!==input.thread)||typeof message.body!=='string')continue
  let body:any;try{body=JSON.parse(message.body)}catch{continue}
  if(body?.job_id!==input.jobId||(body.thread_key!=null&&body.thread_key!==input.thread))continue
  await input.replay(message.body,{feed:'a2a',kind:'direct',type:'reply',from:message.from,corr:message.corr,...(message.thread?{thread:message.thread}:{})})
  if(['codex.job.accepted.v1','codex.job.completed.v1','codex.job.failed.v1'].includes(body.schema))accepted=true
  if(body.schema==='codex.job.rejected.v1'&&['capacity-unavailable','budget-shed'].includes(body.reason))unavailable=body.reason
 }
 return accepted?{kind:'accepted'}:unavailable?{kind:'unavailable',reason:unavailable}:{kind:'unknown'}
}
