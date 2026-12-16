import { z } from 'zod'
import { policySecretPaths,voicePolicySchema, type VoicePolicy } from './policy.ts'

const path=z.string().startsWith('/').refine(value=>!value.split('/').includes('..'))
const name=z.string().regex(/^[a-z0-9][a-z0-9_.-]+$/)
const positive=z.number().int().positive().safe()
export const deploymentSchema=z.object({
  schema:z.literal('alloyium.operator-voice.deployment.v1'),revision:positive,actor:z.string().min(1),reason:z.string().min(1),
  project:name,image:z.string().regex(/^[a-z0-9.-]+(?::[0-9]+)?\/[a-z0-9/_-]+@sha256:[a-f0-9]{64}$/),
  inputDirectory:path,inputOwnerUid:z.number().int().nonnegative(),identityPath:path,statePath:path,backupPath:path,bootstrapFile:path,databaseFile:path,
  identityVolume:name,stateVolume:name,backupVolume:name,networks:z.array(name).min(1),hostIp:z.ipv4(),hostPort:positive.max(65535),probeUrl:z.url(),probeCaFile:path.nullable(),
  memoryBytes:positive,cpuPercent:positive,pidsLimit:positive,tmpfsBytes:positive,stopGraceSeconds:positive,healthIntervalSeconds:positive,healthTimeoutSeconds:positive,healthRetries:positive,
  policy:voicePolicySchema,
}).strict().superRefine((value,ctx)=>{
  if(!value.bootstrapFile.startsWith(value.identityPath+'/')||!value.databaseFile.startsWith(value.statePath+'/'))ctx.addIssue({code:'custom',message:'voice_mount_reference_invalid'})
  if(value.backupPath!==value.policy.storage.backupDirectory)ctx.addIssue({code:'custom',message:'voice_backup_mount_mismatch'})
  const roots=[value.identityPath,value.statePath,value.backupPath]
  if(roots.some((a,i)=>roots.some((b,j)=>i!==j&&(a===b||a.startsWith(b+'/')))))ctx.addIssue({code:'custom',message:'voice_mount_overlap'})
  if(new Set([value.identityVolume,value.stateVolume,value.backupVolume]).size!==3)ctx.addIssue({code:'custom',message:'voice_volume_alias_denied'})
  if(policySecretPaths(value.policy).some(path=>!path.startsWith(value.identityPath+'/'))||!value.policy.bus.inboxDbPath.startsWith(value.statePath+'/')||value.policy.bus.inboxDbPath===value.databaseFile)ctx.addIssue({code:'custom',message:'voice_secret_or_inbox_mount_invalid'})
  if(value.probeCaFile&&!value.probeCaFile.startsWith(value.identityPath+'/'))ctx.addIssue({code:'custom',message:'voice_probe_ca_mount_invalid'})
  const probe=new URL(value.probeUrl)
  if(!['http:','https:'].includes(probe.protocol)||probe.username||probe.password||probe.search||probe.hash||probe.pathname!=='/readyz'||Number(probe.port)!==value.policy.listen.port)ctx.addIssue({code:'custom',message:'voice_probe_invalid'})
})
export type VoiceDeployment=z.infer<typeof deploymentSchema>

/** Render only digest-pinned containers, private volumes, and explicitly enrolled networks. */
export function renderCompose(document:unknown):Record<string,unknown>{
  const input=deploymentSchema.parse(document)
  const policy=input.policy
  const identity={type:'volume',source:'identity',target:input.identityPath,read_only:true,volume:{nocopy:true}}
  const state={type:'volume',source:'state',target:input.statePath,volume:{nocopy:true}}
  const backup={type:'volume',source:'backup',target:input.backupPath,volume:{nocopy:true}}
  const resources={mem_limit:input.memoryBytes,memswap_limit:input.memoryBytes,cpus:input.cpuPercent/100,pids_limit:input.pidsLimit}
  const initialize={image:input.image,user:'0:0',read_only:true,cap_drop:['ALL'],cap_add:['CHOWN','DAC_OVERRIDE','FOWNER'],security_opt:['no-new-privileges:true'],network_mode:'none',restart:'no',...resources,
    command:['bun','/app/main.js','--materialize','--input',input.inputDirectory,'--input-owner',String(input.inputOwnerUid),'--identity-root',input.identityPath,'--state-root',input.statePath,'--backup-root',input.backupPath],
    volumes:[{type:'bind',source:input.inputDirectory,target:input.inputDirectory,read_only:true},{...identity,read_only:false},state,backup]}
  // The pinned role image fixes USER10001:10001 and /app/main.js (image/Dockerfile).
  // Its TMPDIR=/tmp scratch has owner-only mode0700. These are image/security ABI values;
  // only its capacity is mutable. CI checks the resolved options against the actual image.
  const runtime={image:input.image,user:'10001:10001',read_only:true,cap_drop:['ALL'],security_opt:['no-new-privileges:true'],restart:'unless-stopped',stop_grace_period:input.stopGraceSeconds+'s',...resources,
    command:['bun','/app/main.js','--bootstrap',input.bootstrapFile,'--state',input.databaseFile],
    volumes:[identity,state,backup],tmpfs:[`/tmp:rw,nosuid,nodev,noexec,size=${input.tmpfsBytes},mode=0700,uid=10001,gid=10001`],
    networks:input.networks,ports:[{host_ip:input.hostIp,published:input.hostPort,target:policy.listen.port,protocol:'tcp'}],
    depends_on:{'enrollment-init':{condition:'service_completed_successfully'}},
    healthcheck:{test:['CMD','bun','/app/main.js','--probe',input.probeUrl,'--probe-timeout',String(input.healthTimeoutSeconds*1000),...(input.probeCaFile?['--ca-file',input.probeCaFile]:[])],interval:input.healthIntervalSeconds+'s',timeout:input.healthTimeoutSeconds+'s',retries:input.healthRetries}}
  return {name:input.project,services:{'enrollment-init':initialize,assistant:runtime},volumes:{identity:{name:input.identityVolume},state:{name:input.stateVolume},backup:{name:input.backupVolume}},networks:Object.fromEntries(input.networks.map(network=>[network,{external:true,name:network}]))}
}

/** Emit one additive dialplan context. The owner includes it without replacing AMW routes. */
export function dialplan(policy:VoicePolicy):string{
  return `[${policy.ari.context}]\nexten => ${policy.ari.extension},1,NoOp(Authenticated personal voice entry)\n same => n,Stasis(${policy.ari.application},${policy.ari.operatorId})\n same => n,Hangup()\n`
}
