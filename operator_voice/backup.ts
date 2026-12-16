import { createHash } from 'node:crypto'
import { chmodSync, existsSync, lstatSync, mkdirSync, readFileSync, readdirSync, unlinkSync, writeFileSync } from 'node:fs'
import { join } from 'node:path'
import { Database } from 'bun:sqlite'
import { VoiceError, type VoicePolicy } from './policy.ts'

/** SQLite performs a transaction-consistent copy while the running agent retains its database. */
export function snapshot(database:string,directory:string,busyTimeoutMs:number,retention:number,now=Date.now()):Record<string,unknown>{
  if(!Number.isSafeInteger(retention)||retention<=0||!Number.isSafeInteger(busyTimeoutMs)||busyTimeoutMs<=0||busyTimeoutMs>2_147_483_647)throw new VoiceError('voice_backup_limits_invalid')
  mkdirSync(directory,{recursive:true,mode:0o700})
  const root=lstatSync(directory);const source=lstatSync(database)
  if(!root.isDirectory()||root.uid!==process.getuid?.()||root.mode&0o077||!source.isFile()||source.mode&0o077||source.uid!==process.getuid?.())throw new VoiceError('voice_backup_not_private')
  const name=now+'-'+crypto.randomUUID()+'.sqlite'
  const target=join(directory,name)
  const db=new Database(database,{strict:true})
  try{
    db.exec('PRAGMA busy_timeout='+busyTimeoutMs)
    const check=db.query('PRAGMA quick_check').get() as Record<string,string>
    if(Object.values(check)[0]!=='ok')throw new VoiceError('voice_database_check_failed')
    db.query('VACUUM INTO ?').run(target)
  }finally{db.close()}
  chmodSync(target,0o600)
  const restored=new Database(target,{readonly:true,strict:true})
  try{if(Object.values(restored.query('PRAGMA quick_check').get() as object)[0]!=='ok')throw new VoiceError('voice_snapshot_check_failed')}finally{restored.close()}
  const result={schema:'alloyium.operator-voice.snapshot.v1',createdAt:now,file:name,sha256:createHash('sha256').update(readFileSync(target)).digest('hex')}
  writeFileSync(target+'.json',JSON.stringify(result)+'\n',{mode:0o600,flag:'wx'})
  const own=readdirSync(directory).filter(file=>/^\d+-[0-9a-f-]{36}\.sqlite\.json$/.test(file)).sort((a,b)=>Number(b.split('-')[0])-Number(a.split('-')[0]))
  for(const file of own.slice(retention)){
    const manifest=join(directory,file);const data=manifest.slice(0,-5)
    if(lstatSync(manifest).isFile()&&existsSync(data)&&lstatSync(data).isFile()){
      const record=JSON.parse(readFileSync(manifest,'utf8'))
      if(record.schema===result.schema&&record.file===file.slice(0,-5)){unlinkSync(data);unlinkSync(manifest)}
    }
  }
  return result
}

export function backupCommand(runtime:string,entrypoint:string,database:string,policy:VoicePolicy):string[]{
  return [runtime,entrypoint,'--snapshot','--state',database,'--destination',policy.storage.backupDirectory,'--busy-timeout',String(policy.storage.busyTimeoutMs),'--retention',String(policy.storage.backupRetentionCount)]
}
