import { isCredentialMaterial } from '../runtime/runtime_config_import_credentials.ts'
import { walkImportValue } from '../runtime/runtime_config_import_walk.ts'
import { voicePolicySchema,VOICE_POLICY_KEY } from './operator_voice_config.ts'

// These are reference positions in the versioned wire schema, not runtime settings.
const files=new Set(['storage.backupDirectory','listen.certificateFile','listen.keyFile','ari.usernameFile','ari.passwordFile','media.usernameFile','media.passwordFile','voice.sttTokenFile','voice.ttsTokenFile','voice.modelTokenFile','context.taskboardTokenFile','context.brainTokenFile','operators.#.pinHashFile','bus.credsPath','bus.signingKeyPath','bus.inboxDbPath'])
const uris=new Set(['ari.url','voice.sttUrl','voice.ttsUrl','voice.modelUrl','context.taskboardUrl','context.brainUrl','bus.natsUrl','bus.redisUrl'])
const identifiers=new Set(['agentId','hostId','ari.application','ari.mediaClient','ari.channelPrefix','ari.context','ari.extension','ari.operatorId','voice.model','voice.voice','context.brainSource','operators.#.id','operators.#.callbackContact','operators.#.allowedPeers.#','contacts.#.id','peers.#.id'])
const labels=new Set(['token','tokens','secret','secrets','seed','key','credential','credentials'])
const blob=/[A-Fa-f0-9]{32,}|[A-Za-z0-9]{24,}/

/** Bound traversal before schema parsing. Unknown keys and malformed shapes get no exception. */
export function isVoicePolicyDocument(value:unknown,key?:string):boolean{
  if(key!==VOICE_POLICY_KEY)return false
  try{for(const _ of walkImportValue(value)){/* Use the existing depth, node, string and collection limits. */}}
  catch{return false}
  return voicePolicySchema.safeParse(value).success
}

function safePart(part:string):boolean{return labels.has(part)||!isCredentialMaterial(part)}
function pathReference(value:string):boolean{
  return value.length<=4096&&value.startsWith('/')&&/^\/[A-Za-z0-9._/-]+$/.test(value)
    &&value.split('/').every(part=>part!=='.'&&part!=='..'&&safePart(part))
}
function uriReference(value:string):boolean{
  if(value.length>4096||/[\p{Cc}\p{Cf}\p{Cs}\\]/u.test(value))return false
  try{
    const url=new URL(value)
    if(!['http:','https:','nats:','tls:','redis:','rediss:'].includes(url.protocol)||url.username||url.password||url.search||url.hash)return false
    const raw=value.split('/');const authority=raw[2]??''
    const colon=authority.lastIndexOf(':')
    if(colon>=0&&/^[0-9]+$/.test(authority.slice(colon+1))){
      const port=Number(authority.slice(colon+1));if(port<1||port>65535)return false
      raw[2]=authority.slice(0,colon)
    }
    return raw.every(part=>part!=='.'&&part!=='..'&&safePart(part))
      &&url.hostname.split('.').every(safePart)&&url.pathname.split('/').every(safePart)
  }catch{return false}
}

/** Preserve all credential detection outside closed, grammar-checked reference slots. */
export function isVoiceReference(value:string,fields:readonly(string|number)[],key?:string):boolean{
  if(key!==VOICE_POLICY_KEY)return false
  const slot=fields.map(field=>typeof field==='number'?'#':field).join('.')
  if(files.has(slot))return pathReference(value)
  if(uris.has(slot))return uriReference(value)
  return identifiers.has(slot)&&/^[A-Za-z0-9][A-Za-z0-9._:/-]{0,127}$/.test(value)&&!blob.test(value)&&!isCredentialMaterial(value,'value',true)
}

/** The output walker supplies trusted structural paths, not input-derived dotted keys. */
export function voicePolicyRoot(path:string):string|null{
  return /^(\$(?:\.document(?:\.snapshot)?)?\.config\[\d+\]\.value)(?=\.|\[|$)/.exec(path)?.[1]??null
}
export function voicePolicyFields(path:string,root:string):Array<string|number>|null{
  const suffix=path.slice(root.length);const result:Array<string|number>=[];let end=0
  for(const match of suffix.matchAll(/\.([A-Za-z_][A-Za-z0-9_]*)|\[([0-9]+)\]/g)){
    if(match.index!==end)return null
    result.push(match[1]??Number(match[2]));end+=match[0].length
  }
  return end===suffix.length?result:null
}
