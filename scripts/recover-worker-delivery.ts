#!/usr/bin/env bun
// Operator-only, one-shot recovery. It never starts a model worker.
import { lstat, readFile, writeFile, rename, open, unlink } from 'node:fs/promises'
import { join } from 'node:path'
import { createPrivateKey, createPublicKey, randomUUID } from 'node:crypto'
import { parseRecoveryRegistry, recoveryLimits, recoveryPortalUrl, recoveryTiming, selectRecoveryTarget } from '../src/transport/delivery_recovery_settings.ts'
import { operatorDeploymentContract } from '../src/runtime/operator_deployment.ts'

async function protectedRead(path: string, maxBytes: number): Promise<Buffer> {
  const stat=await lstat(path)
  if (!stat.isFile() || stat.isSymbolicLink() || stat.uid !== process.getuid?.() || (stat.mode & 0o077) || stat.size > maxBytes) throw new Error('recovery_private_file_invalid')
  return readFile(path)
}
function flag(args: string[], name: string): string {
  const index=args.indexOf(name), value=args[index+1]
  if (index<0 || !value || value.startsWith('--')) throw new Error('recovery_required_flag_missing')
  return value
}
export async function assertPrivateRollout(path:string):Promise<void>{
  const stat=await lstat(path)
  if(!stat.isFile()||stat.isSymbolicLink()||stat.uid!==process.getuid?.()||(stat.mode&0o077)||stat.size>512*1024*1024)throw new Error('recovery_source_file_invalid')
}
export async function verifyStartForPublication(proof: import('../src/transport/a2a-channel.ts').Envelope, refs: import('../src/transport/delivery_recovery.ts').RecoveryReferences, agentPub:Uint8Array,portalPub:Uint8Array,attest:(proof:unknown,refs:unknown)=>Promise<unknown>):Promise<void>{
  const protocol=await import('../src/transport/delivery_recovery.ts')
  await protocol.verifyRecoveryStartSignature(proof,refs,agentPub)
  if(proof.enc)await protocol.verifyStartAttestation(await attest(proof,refs),refs,portalPub)
  else await protocol.verifyRecoveryStart(proof,refs,agentPub)
}
async function main(args: string[]): Promise<void> {
  if (args.includes('--execute')===args.includes('--verify-only')) throw new Error('recovery_requires_explicit_mode')
  // The portal endpoint is protected deployment configuration (ALLOYIUM_PORTAL_URL in the bootstrap file).
  if (args.includes('--portal-url')) throw new Error('recovery_portal_url_flag_removed')
  const bootstrap=(await protectedRead(flag(args,'--bootstrap-file'),64*1024)).toString()
  for (const line of bootstrap.split('\n')) {
    if (!line || line.startsWith('#')) continue
    const match=line.match(/^([A-Z][A-Z0-9_]*)=(.*)$/)
    if (!match) throw new Error('recovery_bootstrap_invalid')
    if (/^(A2A_|ALLOYIUM_|NATS_URL$|REDIS_URL$)/.test(match[1])) process.env[match[1]]=match[2]
  }
  // The deployment contract owns the paired NATS/Redis endpoints and the namespace prefixes.
  let contract: ReturnType<typeof operatorDeploymentContract>
  try { contract=operatorDeploymentContract(process.env,process.env.REDIS_URL,process.env.A2A_AGENT_ID ?? '') } catch { throw new Error('recovery_managed_contract_required') }
  const limits=recoveryLimits(process.env)
  const timing=recoveryTiming(process.env,args.includes('--deadline-ms')?flag(args,'--deadline-ms'):undefined)
  // Process-level stop after the run deadline plus the configured margin; the journal stays on disk.
  setTimeout(()=>{console.error('delivery_recovery_hard_deadline; preserve evidence; no worker start');process.exit(1)},timing.deadlineMs+timing.hardStopMarginMs).unref()
  // The registry names every authorized recovery target and its service unit; the variable only names the file.
  const registryFile=process.env.A2A_RECOVERY_REGISTRY_FILE
  if (!registryFile) throw new Error('recovery_registry_required')
  let targets: ReturnType<typeof parseRecoveryRegistry>
  try { targets=parseRecoveryRegistry(JSON.parse((await protectedRead(registryFile,65536)).toString())) } catch { throw new Error('recovery_registry_invalid') }
  const protocol=await import('../src/transport/delivery_recovery.ts')
  const {runRecovery}=await import('../src/transport/delivery_recovery_runner.ts')
  const {A2AChannel}=await import('../src/transport/a2a-channel.ts')
  const {deliverCriticalReply}=await import('../src/transport/critical_reply_delivery.ts')
  const {RedisClient}=await import('bun')
  const refs=protocol.recoveryReferences(JSON.parse((await protectedRead(flag(args,'--manifest'),16384)).toString()))
  // Exact identity, signing-key, inactive-owner and debt checks all use this one registry record.
  const target=selectRecoveryTarget(targets,refs,process.env.A2A_AGENT_ID)
  const text=(await protectedRead(flag(args,'--output-file'),protocol.MAX_RECOVERY_BYTES)).toString('utf8')
  const proof=JSON.parse((await protectedRead(flag(args,'--start-proof'),6144)).toString())
  const sourcePath=flag(args,'--source-rollout')
  await assertPrivateRollout(sourcePath)
  await (await import('../src/transport/delivery_recovery_source.ts')).verifyRecoverySource(sourcePath,refs,text)
  const seed=protocol.seedBytes(await protectedRead(process.env.A2A_SIGNING_KEY ?? '',4096))
  const privateKey=createPrivateKey({key:Buffer.concat([Buffer.from('302e020100300506032b657004220420','hex'),seed]),format:'der',type:'pkcs8'})
  const agentPub=new Uint8Array(createPublicKey(privateKey).export({format:'der',type:'spki'}).subarray(-32))
  await protocol.verifyRecoveryStartSignature(proof,refs,agentPub)
  if(!proof.enc)await protocol.verifyRecoveryStart(proof,refs,agentPub)
  const pubFile=flag(args,'--portal-public-key-file'), pubStat=await lstat(pubFile)
  if (!pubStat.isFile() || pubStat.isSymbolicLink() || (pubStat.mode & 0o022) || ![0,process.getuid?.()].includes(pubStat.uid) || pubStat.size>256) throw new Error('recovery_public_key_file_invalid')
  const portalPub=Buffer.from((await readFile(pubFile)).toString().trim(),'base64')
  if (portalPub.length!==32) throw new Error('recovery_public_key_invalid')
  if(args.includes('--verify-only')&&proof.enc)throw new Error('recovery_encrypted_start_requires_authenticated_portal')
  if(args.includes('--verify-only')){console.log(JSON.stringify({ok:true,mode:'verified-offline',recovery_id:protocol.recoveryId(refs),output_sha256:refs.output_sha256,output_bytes:refs.output_bytes}));return}
  const token=(await protectedRead(flag(args,'--portal-token-file'),4096)).toString().trim()
  const portal=recoveryPortalUrl(process.env)
  const journalDir=flag(args,'--journal-dir'), dirStat=await lstat(journalDir)
  if (!dirStat.isDirectory() || dirStat.isSymbolicLink() || dirStat.uid!==process.getuid?.() || (dirStat.mode & 0o077)) throw new Error('recovery_journal_directory_invalid')
  const selected=timing.deadlineMs
  const id=protocol.recoveryId(refs), journal=join(journalDir,id+'.json'), lock=await open(journal+'.lock','wx',0o600)
  const controller=new AbortController()
  const redis=new RedisClient(process.env.REDIS_URL!)
  const lifecyclePrefix=contract.namespace.A2A_LAUNCHER_KEY_PREFIX
  const presencePrefix=contract.namespace.A2A_PRESENCE_KEY_PREFIX
  const channel=new A2AChannel(async()=>{}, { enabled:true,toolOnly:true,agentId:target.agent_id,sigAlg:'ed25519',signingKeyPath:process.env.A2A_SIGNING_KEY,transportAuth:process.env.A2A_TRANSPORT_AUTH as any,maxSendBytes:limits.envelopeCap })
  const checkInactive=async()=>{
    const proc=Bun.spawn(['systemctl','--user','show',target.service_unit,'--property=ActiveState','--value'],{stdout:'pipe',stderr:'ignore'})
    const timer=setTimeout(()=>proc.kill('SIGKILL'),timing.inactiveCheckTimeoutMs)
    try {
      if (await proc.exited!==0 || (await new Response(proc.stdout).text()).trim()!=='inactive') throw new Error('recovery_worker_not_inactive')
    } finally { clearTimeout(timer) }
  }
  let timer: ReturnType<typeof setTimeout> | undefined
  try {
    const operation=async()=>{
      const pubPrefix=contract.namespace.A2A_PUBKEY_KEY_PREFIX
      if (await redis.get(pubPrefix+refs.agent_id)!==Buffer.from(agentPub).toString('base64') || await redis.get(pubPrefix+refs.requester)!==portalPub.toString('base64')) throw new Error('recovery_provisioned_key_mismatch')
      const login=await fetch(new URL('/api/portal-inbox/login',portal),{method:'POST',headers:{'content-type':'application/json',origin:portal.origin},body:JSON.stringify({token}),signal:controller.signal,redirect:'error'})
      const cookie=login.headers.get('set-cookie')?.split(';')[0]
      if(!login.ok || !cookie)throw new Error('recovery_portal_login_failed')
      const sessionResponse=await fetch(new URL('/api/portal-inbox/session',portal),{headers:{cookie},signal:controller.signal,redirect:'error'})
      const session=await sessionResponse.json() as any
      if(session.recovery_receipts_supported!==true||session.recovery_receipts_version!==2)throw new Error('recovery_portal_capability_missing')
      if(!sessionResponse.ok || session.operator_id!==refs.operator_id)throw new Error('recovery_operator_identity_mismatch')
      await verifyStartForPublication(proof,refs,agentPub,portalPub,async(exactProof,exactRefs)=>{
        const verificationUrl=new URL('/api/portal-inbox/recovery/verify-start',portal);verificationUrl.searchParams.set('agent',refs.agent_id)
        const verification=await fetch(verificationUrl,{method:'POST',headers:{cookie,origin:portal.origin,'content-type':'application/json'},body:JSON.stringify({references:exactRefs,proof:exactProof}),signal:controller.signal,redirect:'error'})
        if(!verification.ok)throw new Error('recovery_encrypted_start_verification_failed')
        const body=await verification.json() as any
        return body.attestation
      })
      await checkInactive(); await channel.start()
      if (!channel.isStarted()) throw new Error('recovery_publisher_unavailable')
      return runRecovery(refs,text,proof,{
        redis,checkInactive,portalPublicKey:portalPub,lifecyclePrefix,presencePrefix,limits,
        publish:async(body,corr,signal)=>(await deliverCriticalReply(()=>channel.sendTerminalReply({to:target.requester,body,corr}),{maxAttempts:timing.publishAttempts,delayMs:timing.publishRetryDelayMs,signal})).result,
        readReceipt:async(recoveryId,signal)=>{
          const url=new URL('/api/portal-inbox/recovery/'+recoveryId,portal);url.searchParams.set('agent',refs.agent_id)
          const response=await fetch(url,{headers:{cookie},signal,redirect:'error'})
          if(response.status===404)return null
          if(!response.ok)throw new Error('recovery_receipt_http_failed')
          const body=await response.json() as any;return body.ok===true?body.receipt:null
        },
        readAttempt:async()=>{try{return JSON.parse((await protectedRead(journal,65536)).toString())}catch(error){if((error as any).code==='ENOENT')return null;throw error}},
        saveAttempt:async(attempt)=>{
          const staging=journal+'.'+randomUUID()+'.new'
          const file=await open(staging,'wx',0o600)
          try{await file.writeFile(JSON.stringify(attempt));await file.sync()}finally{await file.close()}
          await rename(staging,journal)
          const directory=await open(journalDir,'r');try{await directory.sync()}finally{await directory.close()}
        },
      },controller.signal)
    }
    const timeout=new Promise<never>((_,reject)=>{timer=setTimeout(()=>{controller.abort();reject(new Error('recovery_deadline'))},selected)})
    const result=await Promise.race([operation(),timeout])
    console.log(JSON.stringify({ok:true,recovery_id:id,result}))
  } finally {
    clearTimeout(timer);controller.abort();redis.close();void channel.stop().catch(()=>{});await lock.close();await unlink(journal+'.lock')
  }
}
if(import.meta.main) {
main(process.argv.slice(2)).then(()=>process.exit(0),(error)=>{const code=error instanceof Error && /^recovery_[a-z_]+(?::[a-z_]+)?$/.test(error.message)?error.message:'delivery_recovery_failed';console.error(code+'; preserve journal and receipt evidence; no worker start');process.exit(1)})
}
