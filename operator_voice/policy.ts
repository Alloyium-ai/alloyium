import { constants } from 'node:fs'
import { open,type FileHandle } from 'node:fs/promises'
import {createHash} from 'node:crypto'
import {VOICE_POLICY_KEY,voicePolicySchema,type VoicePolicy} from '../src/realtime/operator_voice_config.ts'
export {VOICE_POLICY_KEY,voicePolicySchema} from '../src/realtime/operator_voice_config.ts'
export type {VoicePolicy} from '../src/realtime/operator_voice_config.ts'

export type PolicyReader = () => Promise<VoicePolicy>

export function policySecretPaths(policy:VoicePolicy):string[]{
  return [policy.ari.usernameFile,policy.ari.passwordFile,policy.media.usernameFile,policy.media.passwordFile,policy.voice.modelTokenFile,policy.context.taskboardTokenFile,policy.context.brainTokenFile,policy.bus.credsPath,policy.bus.signingKeyPath,...policy.operators.map(row=>row.pinHashFile),policy.voice.sttTokenFile,policy.voice.ttsTokenFile,policy.listen.certificateFile,policy.listen.keyFile].filter((path):path is string=>path!==null)
}

export class VoiceError extends Error {
  constructor(readonly code: string) { super(code); this.name = 'VoiceError' }
}

/** Open once, inspect the same descriptor, and refuse symlinks or shared secrets. */
export async function privateText(file: string): Promise<string> {
  const handle = await open(file, constants.O_RDONLY | constants.O_NOFOLLOW)
  try {
    const stat = await handle.stat()
    if (!stat.isFile() || stat.uid !== process.getuid?.() || (stat.mode & 0o077) !== 0) throw new VoiceError('voice_secret_not_private')
    const text = (await handle.readFile('utf8')).trim()
    if (!text) throw new VoiceError('voice_secret_empty')
    return text
  } finally { await handle.close() }
}

export type PrivateIdentityDigest={fingerprint:string;digest:Buffer}
/** Cache only the digest. Every check revalidates the same protected file descriptors. */
export async function privateBasicDigest(files:readonly[string,string],cached:PrivateIdentityDigest|null):Promise<PrivateIdentityDigest>{
  const handles:FileHandle[]=[]
  try{
    for(const file of files)handles.push(await open(file,constants.O_RDONLY|constants.O_NOFOLLOW))
    const metadata=async()=>Promise.all(handles.map(async handle=>{
      const stat=await handle.stat({bigint:true})
      if(!stat.isFile()||stat.uid!==BigInt(process.getuid?.()??-1)||(stat.mode&0o077n)!==0n)throw new VoiceError('voice_secret_not_private')
      return [stat.dev,stat.ino,stat.size,stat.mtimeNs,stat.ctimeNs].join(':')
    }))
    const before=JSON.stringify([files,await metadata()])
    let result=cached
    if(!result||result.fingerprint!==before){
      const values=await Promise.all(handles.map(async handle=>(await handle.readFile('utf8')).trim()))
      if(values.some(value=>!value))throw new VoiceError('voice_secret_empty')
      result={fingerprint:before,digest:createHash('sha256').update('Basic '+Buffer.from(values.join(':')).toString('base64')).digest()}
    }
    if(JSON.stringify([files,await metadata()])!==before)throw new VoiceError('voice_secret_changed')
    return result
  }finally{await Promise.all(handles.map(handle=>handle.close()))}
}

export function operatorPolicy(policy: VoicePolicy, operator: string) {
  const result = policy.operators.find(row => row.id === operator)
  if (!result) throw new VoiceError('voice_operator_not_enrolled')
  return result
}

export function callbackWindow(policy: VoicePolicy, now: number): boolean {
  const parts = new Intl.DateTimeFormat('en-US', { timeZone: policy.callbacks.timezone, weekday: 'short', hour: '2-digit', minute: '2-digit', hourCycle: 'h23' }).formatToParts(now)
  const get = (type: string) => parts.find(p => p.type === type)!.value
  const day = ['Sun', 'Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat'].indexOf(get('weekday'))
  const minute = Number(get('hour')) * 60 + Number(get('minute'))
  return policy.callbacks.windows.some(row => row.day === day && minute >= row.start && minute < row.end)
}
