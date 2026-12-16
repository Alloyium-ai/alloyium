import { constants } from 'node:fs'
import { open,mkdir,lstat,rename,unlink } from 'node:fs/promises'
import { createHash,randomUUID } from 'node:crypto'
import { join } from 'node:path'
import { z } from 'zod'
import { VoiceError } from './policy.ts'

const hash=z.string().regex(/^[a-f0-9]{64}$/)
const file=z.string().regex(/^[a-zA-Z0-9][a-zA-Z0-9_.-]*$/).refine(value=>!['.','..'].includes(value))
const manifest=z.object({schema:z.literal('alloyium.operator-voice.enrollment.v1'),files:z.array(z.object({name:file,target:z.enum(['identity','state']),sha256:hash}).strict()).min(1)}).strict()

async function inputFile(path:string,owner:number):Promise<Buffer>{
  const handle=await open(path,constants.O_RDONLY|constants.O_NOFOLLOW)
  try{const stat=await handle.stat();if(!stat.isFile()||stat.uid!==owner||stat.mode&0o077)throw new VoiceError('voice_enrollment_input_not_private');return await handle.readFile()}
  finally{await handle.close()}
}

/** The root initialization container writes only its private named volumes. */
export async function materialize(input:string,owner:number,roots:{identity:string;state:string;backup:string}):Promise<void>{
  const directory=await lstat(input)
  if(!directory.isDirectory()||directory.uid!==owner||directory.mode&0o077)throw new VoiceError('voice_enrollment_directory_not_private')
  const plan=manifest.parse(JSON.parse((await inputFile(join(input,'manifest.json'),owner)).toString('utf8')))
  if(new Set(plan.files.map(row=>row.target+'/'+row.name)).size!==plan.files.length)throw new VoiceError('voice_enrollment_duplicate_target')
  const staged=[]
  for(const row of plan.files){
    const bytes=await inputFile(join(input,row.name),owner)
    if(createHash('sha256').update(bytes).digest('hex')!==row.sha256)throw new VoiceError('voice_enrollment_hash_mismatch')
    staged.push({row,bytes})
  }
  for(const path of Object.values(roots)){
    await mkdir(path,{recursive:true,mode:0o700});const stat=await lstat(path)
    if(!stat.isDirectory())throw new VoiceError('voice_enrollment_target_invalid')
    const handle=await open(path,constants.O_RDONLY|constants.O_NOFOLLOW)
    try{await handle.chmod(0o700);await handle.chown(10001,10001)}finally{await handle.close()}
  }
  for(const {row,bytes} of staged){
    const path=join(roots[row.target],row.name)
    let current:string|null=null
    try{const existing=await open(path,constants.O_RDONLY|constants.O_NOFOLLOW);try{const stat=await existing.stat();if(!stat.isFile()||stat.uid!==10001||stat.mode&0o077)throw new VoiceError('voice_enrollment_target_not_private');current=createHash('sha256').update(await existing.readFile()).digest('hex')}finally{await existing.close()}}
    catch(error){if((error as NodeJS.ErrnoException).code!=='ENOENT')throw error}
    // Consumer floors and keys advance after bootstrap. Initialization never restores an older copy.
    if(current===row.sha256 || (current!==null&&row.target==='state'))continue
    if(current!==null)throw new VoiceError('voice_identity_volume_immutable')
    const temporary=path+'.'+randomUUID()+'.new';const output=await open(temporary,constants.O_WRONLY|constants.O_CREAT|constants.O_EXCL|constants.O_NOFOLLOW,0o600)
    try{await output.writeFile(bytes);await output.chown(10001,10001);await output.sync()}catch(error){await unlink(temporary).catch(()=>{});throw error}finally{await output.close()}
    await rename(temporary,path)
  }
}
