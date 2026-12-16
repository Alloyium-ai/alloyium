import {readFileSync} from 'node:fs'
import {resolve} from 'node:path'
import {fileURLToPath} from 'node:url'

const schema='alloyium.operator-voice.registry-proof.v1'
const accept='application/vnd.oci.image.manifest.v1+json, application/vnd.docker.distribution.manifest.v2+json, application/vnd.oci.image.index.v1+json, application/vnd.docker.distribution.manifest.list.v2+json'
class ProofError extends Error {
  constructor(code,phase,statuses){super(code);this.code=code;this.phase=phase;this.statuses={...statuses}}
}
const refuse=(code,phase,statuses)=>{throw new ProofError(code,phase,statuses)}

function target(reference){
  const match=/^([a-z0-9.-]+(?::[0-9]+)?)\/([a-z0-9_-]+(?:\/[a-z0-9_.-]+)+)@(sha256:[a-f0-9]{64})$/.exec(reference)
  if(!match)refuse('voice_registry_reference_invalid','input',{})
  if(match[2].split('/').some(part=>part==='.'||part==='..'))refuse('voice_registry_reference_invalid','input',{})
  const origin=new URL('https://'+match[1]).origin
  return {origin,scope:'repository:'+match[2]+':pull',manifest:origin+'/v2/'+match[2]+'/manifests/'+match[3]}
}
function limits(input){
  if(!input||!['timeoutMs','maxBytes'].every(key=>Number.isSafeInteger(input[key])&&input[key]>0&&input[key]<=2147483647))refuse('voice_registry_probe_bounds_required','input',{})
  return input
}
function tokenEndpoint(header,destination,statuses){
  if(typeof header!=='string'||!/^Bearer\s+/i.test(header))refuse('voice_registry_bearer_challenge_required','challenge',statuses)
  const text=header.replace(/^Bearer\s+/i,'');const fields=new Map();let end=0
  for(const match of text.matchAll(/([A-Za-z][A-Za-z0-9_-]*)="([^"\\]*)"/g)){
    if(!/^[\s,]*$/.test(text.slice(end,match.index)))refuse('voice_registry_challenge_invalid','challenge',statuses)
    const key=match[1].toLowerCase()
    if(fields.has(key))refuse('voice_registry_challenge_invalid','challenge',statuses)
    fields.set(key,match[2]);end=match.index+match[0].length
  }
  if(!/^[\s,]*$/.test(text.slice(end))||!fields.has('realm'))refuse('voice_registry_challenge_invalid','challenge',statuses)
  let url
  try{url=new URL(fields.get('realm'))}catch{refuse('voice_registry_challenge_invalid','challenge',statuses)}
  if(url.protocol!=='https:'||url.origin!==destination.origin||url.username||url.password||url.hash)refuse('voice_registry_challenge_origin_invalid','challenge',statuses)
  // Forgejo can advertise a generic wildcard. Request only this image's pull scope.
  if(fields.has('scope')&&!['*',destination.scope].includes(fields.get('scope')))refuse('voice_registry_challenge_scope_invalid','challenge',statuses)
  if(fields.has('service'))url.searchParams.set('service',fields.get('service'))
  url.searchParams.set('scope',destination.scope)
  return url.href
}
async function cancel(response){try{await response.body?.cancel()}catch{/* Cleanup does not replace the observed status. */}}
async function request(url,headers,settings,fetcher,phase,statuses){
  try{return await fetcher(url,{headers,credentials:'omit',redirect:'error',signal:AbortSignal.timeout(settings.timeoutMs)})}
  catch{refuse('voice_registry_transport_failed',phase,statuses)}
}
async function anonymousToken(response,settings,statuses){
  const reader=response.body?.getReader();const chunks=[];let size=0
  if(!reader)refuse('voice_registry_token_invalid','token',statuses)
  try{
    for(;;){
      const next=await reader.read();if(next.done)break
      size+=next.value.length
      if(size>settings.maxBytes)refuse('voice_registry_token_body_limit','token',statuses)
      chunks.push(next.value)
    }
  }catch(error){
    if(error instanceof ProofError)throw error
    refuse('voice_registry_transport_failed','token',statuses)
  }finally{try{await reader.cancel()}catch{}}
  let body
  try{body=JSON.parse(Buffer.concat(chunks).toString('utf8'))}catch{refuse('voice_registry_token_invalid','token',statuses)}
  if(!body||Array.isArray(body)||typeof body!=='object')refuse('voice_registry_token_invalid','token',statuses)
  const own=key=>Object.hasOwn(body,key)
  if(own('token')&&own('access_token')&&body.token!==body.access_token)refuse('voice_registry_token_invalid','token',statuses)
  const value=own('token')?body.token:own('access_token')?body.access_token:undefined
  if(typeof value!=='string'||!/^[A-Za-z0-9._~+\/-]+=*$/.test(value))refuse('voice_registry_token_invalid','token',statuses)
  return value
}

/** Prove registry denial without a Docker daemon or its cached image/auth state. */
export async function proveAnonymousRegistry(reference,input,fetcher=fetch){
  const destination=target(reference);const settings=limits(input);const statuses={}
  const first=await request(destination.manifest,{Accept:accept},settings,fetcher,'challenge',statuses)
  statuses.challenge=first.status;const header=first.headers.get('www-authenticate');await cancel(first)
  if(first.status!==401)refuse('voice_registry_challenge_status_invalid','challenge',statuses)
  const endpoint=tokenEndpoint(header,destination,statuses)
  const issued=await request(endpoint,{},settings,fetcher,'token',statuses);statuses.token=issued.status
  if(issued.status!==200){await cancel(issued);refuse('voice_registry_token_status_invalid','token',statuses)}
  const value=await anonymousToken(issued,settings,statuses)
  const final=await request(destination.manifest,{Accept:accept,Authorization:'Bearer '+value},settings,fetcher,'manifest',statuses)
  statuses.manifest=final.status;await cancel(final)
  if(![401,403].includes(final.status))refuse('voice_registry_anonymous_denial_required','manifest',statuses)
  return {schema,state:'anonymous-denied',reference,statuses}
}

if(process.argv[1]&&resolve(process.argv[1])===fileURLToPath(import.meta.url)){
  const [reference,boundsFile]=process.argv.slice(2)
  try{
    const settings=JSON.parse(readFileSync(boundsFile,'utf8'))
    console.log(JSON.stringify(await proveAnonymousRegistry(reference,settings)))
  }catch(error){
    console.log(JSON.stringify({schema,state:'failed',code:error instanceof ProofError?error.code:'voice_registry_probe_failed',phase:error instanceof ProofError?error.phase:'input',statuses:error instanceof ProofError?error.statuses:{}}))
    process.exitCode=1
  }
}
