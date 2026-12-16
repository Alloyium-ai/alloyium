import { beforeAll, afterAll, describe, expect, test } from 'bun:test'
import { Database } from 'bun:sqlite'
import { RedisClient } from 'bun'
import { generateKeyPairSync } from 'node:crypto'
import { mkdtempSync, writeFileSync, rmSync, readFileSync, chmodSync, statSync, symlinkSync, mkdirSync, existsSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { canonical, importEd25519Seed, signCanonical, encryptDirectEnvelopeBody, type Envelope } from '../src/transport/a2a-channel.ts'
import { canonicalJson } from '../src/runtime/runtime_config_plane.ts'
import { sha256Hex, putBlob, type BlobRedis } from '../src/transport/output_transport.ts'
import { PortalSendOutboxStore } from '../src/portal/portal_send_outbox.ts'
import { PortalDeliveryRecoveryStore } from '../src/portal/portal_delivery_recovery.ts'
import { recoveryId, recoveryReferences, verifyRecoveryStart, verifyRecoveryReceipt, signRecoveryReceipt, RECEIPT_SCHEMA, type RecoveryReferences } from '../src/transport/delivery_recovery.ts'
import { buildRecoveryEnvelope, runRecovery, type RecoveryAttempt } from '../src/transport/delivery_recovery_runner.ts'
import { recoveryLimits } from '../src/transport/delivery_recovery_settings.ts'
// The documented defaults: the A2A send limit, the preview size and the receipt poll interval.
const LIMITS=recoveryLimits({})
import { verifyRecoverySource } from '../src/transport/delivery_recovery_source.ts'
import { verifyStartForPublication, assertPrivateRollout } from '../scripts/recover-worker-delivery.ts'
import { secureRecoveryDatabasePath } from '../src/transport/recovery_storage.ts'
import { settleRecovery } from '../src/transport/delivery_recovery_cas.ts'

function keypair(){const k=generateKeyPairSync('ed25519');return {seed:k.privateKey.export({format:'der',type:'pkcs8'}).subarray(-32),pub:k.publicKey.export({format:'der',type:'spki'}).subarray(-32)}}
const agent=keypair(), portal=keypair(), text='中🙂 output '.repeat(1000).trim()
const at='2026-10-03T10:00:00.000Z', startedAt='2026-10-03T09:59:00.000Z'
const base={agent_id:'agent-1',requester:'a2a-portal',corr:'corr-recovery',session_id:'test-session',thread_id:'test-thread',turn_id:'test-turn',state_since:at,original_at:at,original_outcome:'completed' as const,original_seq_unavailable:true as const,output_sha256:sha256Hex(text),output_bytes:Buffer.byteLength(text),operator_id:'operator',portal_send_id:'original-send',start_reply_id:'start-id'}
const rows=[{timestamp:startedAt,type:'event_msg',payload:{type:'task_started',turn_id:base.turn_id}},{timestamp:at,type:'response_item',payload:{type:'message',role:'assistant',content:[{type:'output_text',text}]}},{timestamp:at,type:'event_msg',payload:{type:'task_complete',turn_id:base.turn_id}}]
let refs:RecoveryReferences, proof:Envelope
let directory:string
const good=(ok=true,error='')=>({content:[{text:JSON.stringify({ok,error})}]})
function fakeRedis(){const map=new Map<string,string>();const redis:BlobRedis={async get(k){return map.get(k)??null},async send(cmd,args){if(cmd==='SET'){map.set(args[0]!,args[1]!);return 'OK'}if(cmd==='EVAL'&&args[1]==='4'&&args[6]==='SET'){map.set(args[5]!,args[7]!);return 'OK'}if(cmd==='EVAL'&&args[1]==='4'&&args[6]==='DEL')return Number(map.delete(args[5]!));throw new Error('unexpected command')}};return {redis,map}}
const snapshot=()=>JSON.stringify({schema:'alloyium.worker.lifecycle.v1',state:'error',reason:'terminal-delivery-failed',state_since:at,queue_count:0,active_count:0,last_terminal:{delivered:false,at,job_ref:refs.job_ref,outcome:'completed'},delivery_debt:{delivered:false,at,job_ref:refs.job_ref,outcome:'completed'}})
beforeAll(async()=>{
 directory=mkdtempSync(join(tmpdir(),'delivery-recovery-'))
 proof={v:1,id:base.start_reply_id,from:base.agent_id,to:base.requester,type:'reply',corr:base.corr,ts:startedAt,alg:'ed25519',body:JSON.stringify({schema:'codex.turn.started.v1',session_id:base.session_id,thread_id:base.thread_id,turn_id:base.turn_id,seq:19})}
 proof.sig=await signCanonical('ed25519',await importEd25519Seed(agent.seed),canonical(proof))
 refs=recoveryReferences({...base,job_ref:'job:'+sha256Hex(`realtime:${base.session_id}:${base.corr}`).slice(0,16),evidence_sha256:sha256Hex(canonicalJson(rows)),start_proof_sha256:sha256Hex(canonical(proof))})
})
afterAll(()=>rmSync(directory,{recursive:true,force:true}))
async function receipt(replyId='recovery-reply'){return signRecoveryReceipt({schema:RECEIPT_SCHEMA,recovery_id:recoveryId(refs),references:refs,reply_id:replyId,send_id:'original-send',received_at:at,full_output_persisted:true},portal.seed)}

describe('recovery proof and source',()=>{
 test('signed historical start binds the exact routing; terminal sequence stays unknown',async()=>{
  await verifyRecoveryStart(proof,refs,agent.pub)
  await expect(verifyRecoveryStart(proof,{...refs,turn_id:'wrong'},agent.pub)).rejects.toThrow('reference_mismatch')
  await expect(verifyRecoveryStart(proof,refs,portal.pub)).rejects.toThrow('signature_invalid')
  expect(()=>recoveryReferences({...refs,seq:20})).toThrow('sequence')
  expect(()=>recoveryReferences({...refs,original_seq_unavailable:false})).toThrow('sequence')
 })
 test('CLI refuses world-readable transcripts before evidence reads',async()=>{
  const path=join(directory,'permissions.jsonl');writeFileSync(path,'private synthetic transcript',{mode:0o644})
  await expect(assertPrivateRollout(path)).rejects.toThrow('source_file_invalid')
  chmodSync(path,0o600);await assertPrivateRollout(path)
  chmodSync(path,0o640);await expect(assertPrivateRollout(path)).rejects.toThrow('source_file_invalid')
 })
 test('source verification reconstructs exact output and refuses arbitrary replacement',async()=>{
  const path=join(directory,'source.jsonl');writeFileSync(path,[{type:'session_meta',payload:{id:refs.thread_id}},...rows].map(x=>JSON.stringify(x)).join('\n')+'\n')
  await verifyRecoverySource(path,refs,text)
  await expect(verifyRecoverySource(path,refs,text+'wrong')).rejects.toThrow('evidence_mismatch')
  await expect(verifyRecoverySource(path,{...refs,evidence_sha256:'0'.repeat(64)},text)).rejects.toThrow('evidence_mismatch')
 })
 test('CLI encrypted-proof path authenticates exact opaque evidence through the requester',async()=>{
  const encrypted={...proof};delete encrypted.sig
  const sealed=await encryptDirectEnvelopeBody(encrypted,proof.body,portal.pub.toString('base64'));encrypted.body=sealed.body;encrypted.enc=sealed.enc
  encrypted.sig=await signCanonical('ed25519',await importEd25519Seed(agent.seed),canonical(encrypted))
  const encryptedRefs={...refs,start_proof_sha256:sha256Hex(canonical(encrypted))}
  const path=join(directory,'encrypted.sqlite'),outbox=new PortalSendOutboxStore(path),store=new PortalDeliveryRecoveryStore(path)
  outbox.enqueue({schema:'portal.send.outbox.v1',send_id:'original-send',args:{to:refs.agent_id,type:'request',body:JSON.stringify({schema:'codex.session.input.v1',session_id:refs.session_id,thread_key:refs.session_id})},send_mode:'chat',chat_context:null,thread_key:refs.session_id,cwd:null,routed_to:refs.agent_id,reply_tracking:true,queued_at:startedAt});outbox.markPublished('original-send',refs.corr,{ok:true})
  let requests=0
  await verifyStartForPublication(encrypted,encryptedRefs,agent.pub,portal.pub,async(exactProof,exactRefs)=>{requests++;expect(exactProof).toEqual(encrypted);expect(exactRefs).toEqual(encryptedRefs);return store.attestStart(encrypted,encryptedRefs,portal.seed,agent.pub)})
  expect(requests).toBe(1)
  await expect(verifyStartForPublication(encrypted,encryptedRefs,agent.pub,agent.pub,async()=>store.attestStart(encrypted,encryptedRefs,portal.seed,agent.pub))).rejects.toThrow('attestation_signature_invalid')
  store.close();outbox.close()
 })
 test('requester-signed receipt refuses wrong signer, references and missing full-output proof',async()=>{
  const r=await receipt();await verifyRecoveryReceipt(r,refs,portal.pub)
  await expect(verifyRecoveryReceipt(r,refs,agent.pub)).rejects.toThrow('signature_invalid')
  await expect(verifyRecoveryReceipt({...r,full_output_persisted:false},refs,portal.pub)).rejects.toThrow('mismatch')
  await expect(verifyRecoveryReceipt(r,{...refs,corr:'wrong'},portal.pub)).rejects.toThrow()
 })
})
describe('durable portal recovery receipt',()=>{
 test('full content, receipt and matching outbox disposition commit together, and duplicates keep the first receipt',async()=>{
  const path=join(directory,'portal.sqlite');const outbox=new PortalSendOutboxStore(path);const store=new PortalDeliveryRecoveryStore(path)
  outbox.enqueue({schema:'portal.send.outbox.v1',send_id:'original-send',args:{to:refs.agent_id,type:'request',body:JSON.stringify({schema:'codex.session.input.v1',session_id:refs.session_id,thread_key:refs.session_id})},send_mode:'chat',chat_context:null,thread_key:refs.session_id,cwd:null,routed_to:refs.agent_id,reply_tracking:true,queued_at:startedAt})
  outbox.markPublished('original-send',refs.corr,{ok:true})
  const {redis,map}=fakeRedis();const blob=await putBlob(redis,{text});const envelope=buildRecoveryEnvelope(refs,blob,proof,text,LIMITS.envelopeCap,LIMITS.previewMaxBytes)
  expect(Buffer.byteLength(JSON.stringify(envelope))).toBeLessThanOrEqual(8192)
  expect((envelope as any).seq).toBeUndefined()
  const message={id:'recovery-reply',from:refs.agent_id,to:refs.requester,corr:refs.corr,type:'reply',body:JSON.stringify(envelope)}
  const accepted=await store.acceptVerified(message,refs.requester,redis,portal.seed,agent.pub,()=>false)
  expect(store.read(envelope.recovery_id)).toEqual(accepted);expect(outbox.read('original-send')?.reply_id).toBe(message.id)
  let broadcasts=0;expect(store.drainEvents(()=>{broadcasts++;return true})).toBe(1);expect(broadcasts).toBe(1);expect(store.drainEvents(()=>true)).toBe(0)
  expect(store.output(envelope.recovery_id)).toBe(text);expect(outbox.read('original-send')?.reply_id).toBe(message.id)
  await verifyRecoveryReceipt(accepted,refs,portal.pub)
  map.clear();expect(await store.acceptVerified({...message,id:'duplicate-reply'},refs.requester,redis,portal.seed,agent.pub,()=>true)).toEqual(accepted)
  store.close();outbox.close();const reopened=new PortalDeliveryRecoveryStore(path);expect(reopened.output(envelope.recovery_id)).toBe(text);reopened.close()
 })
 test('receipt insert failure cannot emit completion or mutate the outbox',async()=>{
  const path=join(directory,'abort.sqlite'),outbox=new PortalSendOutboxStore(path),store=new PortalDeliveryRecoveryStore(path)
  outbox.enqueue({schema:'portal.send.outbox.v1',send_id:'original-send',args:{to:refs.agent_id,type:'request',body:JSON.stringify({schema:'codex.session.input.v1',session_id:refs.session_id,thread_key:refs.session_id})},send_mode:'chat',chat_context:null,thread_key:refs.session_id,cwd:null,routed_to:refs.agent_id,reply_tracking:true,queued_at:startedAt});outbox.markPublished('original-send',refs.corr,{ok:true})
  const db=new Database(path);db.exec("CREATE TRIGGER reject_receipt BEFORE INSERT ON portal_delivery_recovery BEGIN SELECT RAISE(ABORT,'synthetic insert failure'); END")
  const {redis}=fakeRedis(),blob=await putBlob(redis,{text}),envelope=buildRecoveryEnvelope(refs,blob,proof,text,LIMITS.envelopeCap,LIMITS.previewMaxBytes);let broadcasts=0
  await expect(store.acceptVerified({id:'abort-reply',from:refs.agent_id,to:refs.requester,corr:refs.corr,type:'reply',body:JSON.stringify(envelope)},refs.requester,redis,portal.seed,agent.pub,()=>{broadcasts++;return true})).rejects.toThrow()
  expect(broadcasts).toBe(0);expect(store.read(envelope.recovery_id)).toBeNull();expect(store.output(envelope.recovery_id)).toBeUndefined();expect(outbox.read('original-send')?.reply_id).toBeNull();expect(store.drainEvents(()=>true)).toBe(0)
  db.close();store.close();outbox.close()
 })
 test('SQLite directory, main file and preexisting sidecars become owner-only; unsafe paths refuse',()=>{
  const folder=join(directory,'privacy');mkdirSync(folder,{mode:0o755})
  const path=join(folder,'store.sqlite'),outbox=new PortalSendOutboxStore(path)
  chmodSync(path,0o644);for(const suffix of ['-wal','-shm'])if(existsSync(path+suffix))chmodSync(path+suffix,0o644)
  const store=new PortalDeliveryRecoveryStore(path)
  expect(statSync(folder).mode&0o777).toBe(0o700)
  for(const suffix of ['','-wal','-shm'])if(existsSync(path+suffix))expect(statSync(path+suffix).mode&0o777).toBe(0o600)
  store.close();outbox.close()
  const link=join(directory,'unsafe-link');symlinkSync(folder,link);expect(()=>secureRecoveryDatabasePath(join(link,'store.sqlite'))).toThrow('unsafe')
 })
 test('invalid blob references and wrong requester routes cannot create a receipt',async()=>{
  const {redis}=fakeRedis(),blob=await putBlob(redis,{text}), envelope=buildRecoveryEnvelope(refs,blob,proof,text,LIMITS.envelopeCap,LIMITS.previewMaxBytes)
  const path=join(directory,'invalid.sqlite'),outbox=new PortalSendOutboxStore(path),store=new PortalDeliveryRecoveryStore(path)
  const message={id:'wrong',from:refs.agent_id,to:'other',corr:refs.corr,type:'reply',body:JSON.stringify(envelope)}
  await expect(store.acceptVerified(message,refs.requester,redis,portal.seed,agent.pub,()=>true)).rejects.toThrow('route_mismatch')
  await expect(store.acceptVerified({...message,to:refs.requester,body:JSON.stringify({...envelope,result_ref:'arbitrary:secret'})},refs.requester,redis,portal.seed,agent.pub,()=>true)).rejects.toThrow('envelope_invalid')
  expect(store.read(envelope.recovery_id)).toBeNull();store.close();outbox.close()
 })
 test('wildcard taps cannot invoke recovery receipt handling, and recovery bypasses ordinary first-reply settlement',()=>{
  const source=readFileSync(new URL('../a2a_portal.ts',import.meta.url),'utf8')
  const tap=source.slice(source.indexOf('async function onMessage('),source.indexOf('async function onVerifiedPortalDirect('))
  expect(tap).not.toContain('acceptVerified')
  const verified=source.slice(source.indexOf('async function onVerifiedPortalDirect('),source.indexOf('let redis:'))
  expect(verified).toContain('acceptVerified');expect(verified).toContain('reconcilePortalTerminalReply(message)')
 })
})

describe('bounded recovery runner',()=>{
 test('an ambiguous pending publication never writes another blob or sends again',async()=>{
  const {redis,map}=fakeRedis();map.set('l:lifecycle:agent-1',snapshot());let sends=0,attempt:RecoveryAttempt={recovery_id:recoveryId(refs),phase:'publish_pending'}
  await expect(runRecovery(refs,text,proof,{redis,checkInactive:async()=>{},publish:async()=>{sends++;return good()},readReceipt:async()=>null,readAttempt:async()=>attempt,saveAttempt:async(a)=>{attempt=a},portalPublicKey:portal.pub,lifecyclePrefix:'l:',presencePrefix:'p:',limits:LIMITS},new AbortController().signal)).rejects.toThrow('ambiguous_publish')
  expect(sends).toBe(0);expect(map.size).toBe(1)
 })
 test('a never-settling publication leaves a durable pending attempt and abort prevents later settlement',async()=>{
  const {redis,map}=fakeRedis();map.set('l:lifecycle:agent-1',snapshot());let attempt:RecoveryAttempt|null=null,settle!:(x:unknown)=>void;let calls=0
  const controller=new AbortController(), pending=new Promise(resolve=>{settle=resolve})
  const job=runRecovery(refs,text,proof,{redis,checkInactive:async()=>{},publish:async()=>{calls++;return pending},readReceipt:async()=>null,readAttempt:async()=>attempt,saveAttempt:async(a)=>{attempt=a},portalPublicKey:portal.pub,lifecyclePrefix:'l:',presencePrefix:'p:',limits:LIMITS},controller.signal)
  await Bun.sleep(30);controller.abort();expect(attempt?.phase).toBe('publish_pending');settle(good())
  await expect(job).rejects.toThrow('deadline');expect(calls).toBe(1);expect(JSON.parse(map.get('l:lifecycle:agent-1')!).delivery_debt.delivered).toBe(false)
 })
})

describe('configured recovery limits (CR 6516 finding 4)',()=>{
 test('the envelope fits the configured A2A send limit and the preview stays within its configured size',async()=>{
  const {redis}=fakeRedis(),blob=await putBlob(redis,{text})
  for(const [cap,preview] of [[LIMITS.envelopeCap,LIMITS.previewMaxBytes],[6144,512],[16384,4096]]){
   const envelope=buildRecoveryEnvelope(refs,blob,proof,text,cap,preview)
   expect(Buffer.byteLength(JSON.stringify(envelope))).toBeLessThanOrEqual(cap)
   expect(Buffer.byteLength(envelope.output)).toBeLessThanOrEqual(preview)
  }
  expect(()=>buildRecoveryEnvelope(refs,blob,proof,text,1024,512)).toThrow('recovery_metadata_exceeds_cap')
 })
 test('receipt polling uses the configured interval and continues until the overall deadline',async()=>{
  const {redis,map}=fakeRedis();map.set('l:lifecycle:agent-1',snapshot());let attempt:RecoveryAttempt|null=null
  const controller=new AbortController(),intervals:number[]=[];let reads=0
  // More polls than the earlier fixed count of 40: only the deadline ends the wait.
  const sleep=async(ms:number)=>{intervals.push(ms);if(intervals.length===60)controller.abort()}
  await expect(runRecovery(refs,text,proof,{redis,checkInactive:async()=>{},publish:async()=>good(),readReceipt:async()=>{reads++;return null},
   readAttempt:async()=>attempt,saveAttempt:async(a)=>{attempt=a},portalPublicKey:portal.pub,lifecyclePrefix:'l:',presencePrefix:'p:',
   limits:{...LIMITS,receiptPollMs:75},sleep},controller.signal)).rejects.toThrow('recovery_deadline')
  expect(intervals).toHaveLength(60);expect(new Set(intervals)).toEqual(new Set([75]))
  expect(reads).toBe(61);expect(attempt?.phase).toBe('published')
 })
})

const integration=Bun.which('redis-server')?describe:describe.skip
integration('receipt-backed CAS on isolated Redis',()=>{
 let server:ReturnType<typeof Bun.spawn>,redis:RedisClient
 beforeAll(async()=>{const listener=Bun.listen({hostname:'127.0.0.1',port:0,socket:{data(){}}});const port=listener.port!;listener.stop(true);server=Bun.spawn(['redis-server','--bind','127.0.0.1','--port',String(port),'--save','','--appendonly','no','--dir',directory],{stdout:'ignore',stderr:'ignore'});for(let i=0;i<100;i++){try{redis=new RedisClient(`redis://127.0.0.1:${port}`);await redis.send('PING',[]);return}catch{redis?.close();await Bun.sleep(10)}}throw new Error('fixture Redis unavailable')})
 afterAll(async()=>{redis?.close();server?.kill();await server?.exited})
 test('runner publishes the full saved reply and settles only after the durable requester receipt',async()=>{
  const raw=snapshot();await redis.send('SET',['end:lifecycle:agent-1',raw,'EX','120'])
  const path=join(directory,'end-to-end.sqlite'),outbox=new PortalSendOutboxStore(path),store=new PortalDeliveryRecoveryStore(path)
  outbox.enqueue({schema:'portal.send.outbox.v1',send_id:'original-send',args:{to:refs.agent_id,type:'request',body:JSON.stringify({schema:'codex.session.input.v1',session_id:refs.session_id,thread_key:refs.session_id})},send_mode:'chat',chat_context:null,thread_key:refs.session_id,cwd:null,routed_to:refs.agent_id,reply_tracking:true,queued_at:startedAt});outbox.markPublished('original-send',refs.corr,{ok:true})
  let attempt:RecoveryAttempt|null=null;const phases:string[]=[]
  const result=await runRecovery(refs,text,proof,{redis,checkInactive:async()=>{},portalPublicKey:portal.pub,lifecyclePrefix:'end:',presencePrefix:'ep:',limits:LIMITS,
   readAttempt:async()=>attempt,saveAttempt:async(a)=>{attempt=a;phases.push(a.phase)},readReceipt:async(id)=>store.read(id),
   publish:async(body,corr)=>{expect(corr).toBe(refs.corr);expect(JSON.parse((await redis.get('end:lifecycle:agent-1'))!).last_terminal.delivered).toBe(false);await store.acceptVerified({id:'new-recovery-reply',from:refs.agent_id,to:refs.requester,type:'reply',corr,body},refs.requester,redis,portal.seed,agent.pub,()=>true);return good()},
  },new AbortController().signal)
  expect(result).toBe('settled');expect(phases).toEqual(['prepared','prepared','publish_pending','published','settlement_pending','settled'])
  expect(store.output(recoveryId(refs))).toBe(text);expect(attempt?.receipt?.full_output_persisted).toBe(true)
  expect(JSON.parse((await redis.get('end:lifecycle:agent-1'))!).last_terminal.delivered).toBe(true)
  store.close();outbox.close()
 })
 test('no CAS on forged receipt; active ownership and lifecycle drift refuse; valid settlement preserves the latch and TTL',async()=>{
  const raw=snapshot(),key='test:lifecycle:agent-1';await redis.send('SET',[key,raw,'EX','120'])
  const r=await receipt(),args={redis,refs,expectedRaw:raw,receipt:r,portalPublicKey:portal.pub,lifecyclePrefix:'test:',presencePrefix:'presence:'}
  await expect(settleRecovery({...args,receipt:{...r,signature:'bad'}})).rejects.toThrow()
  expect(await redis.get(key)).toBe(raw)
  await redis.send('SET',['presence:agent-1','owned']);await expect(settleRecovery(args)).rejects.toThrow('worker_owned');await redis.send('DEL',['presence:agent-1'])
  await redis.send('SET',[key,JSON.stringify({...JSON.parse(raw),active_count:1}),'EX','120']);await expect(settleRecovery(args)).rejects.toThrow('changed');await redis.send('SET',[key,raw,'EX','120'])
  expect(await settleRecovery(args)).toBe('settled');const life=JSON.parse((await redis.get(key))!)
  expect(life.state).toBe('error');expect(life.state_since).toBe(refs.state_since);expect(life.delivery_debt).toBeUndefined();expect(life.last_terminal.delivered).toBe(true)
  expect(Number(await redis.send('PTTL',[key]))).toBeGreaterThan(100000)
  expect(await settleRecovery(args)).toBe('already_settled')
  const audit=JSON.parse((await redis.get('test:delivery-recovery:'+recoveryId(refs)))!);expect(audit.receipt.references.output_sha256).toBe(refs.output_sha256)
 })
})
