import {decisiveReviews,listAll,type Api,type ReleasePolicy,type ReleaseTarget} from './taskboard_release_flow.ts'
import type {CarrierFlowAdapter} from './taskboard_release_runtime.ts'
import {CarrierFixController, RedisCarrierStore, CarrierStoreCorruption, admissionMatches, carrierDigest, carrierEpisodeKey, isCarrierKey, validCarrierRequest, type CarrierAuthority, type CarrierEpisode, type CarrierRequest} from './taskboard_carrier_fix.ts'
import {ONESHOT_TERMINAL_STATUSES,isOneshotNonTerminalStatus,normalizeOneshotStatus,type OneshotResultEvent} from './taskboard_oneshot_queue.ts'

export type CarrierNative={repo:string;repo_id:number;head_repo:string;head_repo_id:number;base_repo:string;base_repo_id:number;pr:number;author:string;ref:string;head:string;open:boolean;protected:boolean;carrier_pr:number;carrier_author:string;carrier_repo:string;carrier_repo_id:number;carrier_head_repo:string;carrier_head_repo_id:number;carrier_base_repo:string;carrier_base_repo_id:number;carrier_base:string;carrier_ref:string;carrier_head:string;carrier_open:boolean}
export type CarrierExecution={request_id:string;intake_id:string;job_id:string;source_sha:string;materialized_source_sha:string;publishing_base:string;candidate:string;builder:string;build_status:'DONE';post_verified:true;salvaged:false;max_tokens:number;timeout_seconds:number;endpoint:string;model:string;queue_image_digest:string;queue_source_revision:string}
export type CarrierPromotionIntent={schema:'taskboard.carrier-promotion.intent.v1';id:string;request_id:string;repo:string;ref:string;old_head:string;candidate:string;carrier_pr:number;authority_sha256:string;proof_sha256:string}
export type CarrierProducerRequest={schema:'taskboard.carrier-producer.request.v1';id:string;carrier_request_id:string;intake_entry_id:string;queue_job_id:string;intent_id:string;
  task:number;repo:string;repo_id:number;pr:number;old_head:string;candidate:string;authority:CarrierAuthority;promotion_proof_sha256:string}
export type CarrierAdoptionReceipt={schema:'taskboard.carrier-adoption.receipt.v1';id:string;producer_id:string;contract:'taskboard.carrier-producer.v1';durable:true;binding:CarrierProducerRequest;task_head:string;task_status:'In Progress'|'Review'}
export type CarrierRenewalReceipt={schema:'taskboard.carrier-renewal.receipt.v1';id:string;producer_id:string;contract:'taskboard.carrier-producer.v1';durable:true;binding:CarrierProducerRequest;adoption_receipt_id:string;
  source_ref:string;task_status:'Review';workflow_ready:true;previous_cycles_preserved:true;
  review_requests:{id:number;cycle:number;role:'code-reviewer'|'security-auditor';head:string;status:'active'|'satisfied'}[];
  approval_debt:{role:'code-reviewer'|'security-auditor';request_id:number;head:string;state:'pending'|'approved'|'request_changes'}[];ci_ready:boolean;ci_debt:{head:string;required_gates:string[];state:'pending'|'satisfied'}}
export type ProducerReply<T>={kind:'unavailable'|'pending'|'conflict'}|{kind:'receipt';receipt:T}
/** Runtime requires an accepted authenticated backend. The source-only production default cannot write a task. */
export type CarrierProducerAdapter={adopt(request:CarrierProducerRequest):Promise<ProducerReply<CarrierAdoptionReceipt>>;
  renew(request:CarrierProducerRequest,adoption:CarrierAdoptionReceipt):Promise<ProducerReply<CarrierRenewalReceipt>>;
  verify(request:CarrierProducerRequest,receipt:CarrierAdoptionReceipt|CarrierRenewalReceipt):Promise<boolean>}
export function unavailableCarrierProducer():CarrierProducerAdapter{return {adopt:async()=>({kind:'unavailable'}),renew:async()=>({kind:'unavailable'}),verify:async()=>false}}
export type CarrierResultIO={controller:CarrierFixController;store:RedisCarrierStore;
  native(request:CarrierRequest,carrierPr:number):Promise<CarrierNative>;execution(request:CarrierRequest,event:OneshotResultEvent):Promise<CarrierExecution>;
  executionClosed(request:CarrierRequest,intakeId:string):Promise<boolean>;
  proof(request:CarrierRequest,candidate:string):Promise<{identity:string}>;
  remote(request:CarrierRequest,candidate:string):Promise<string>;
  publish(request:CarrierRequest,intent:CarrierPromotionIntent):Promise<void>;
  producer:CarrierProducerAdapter;
  closeCarrier(request:CarrierRequest,carrierPr:number,deliveryId:string):Promise<void>;
  maxRecoveryEpisodes:number;maxQuarantineEvents:number}
const boundedPositive=(v:unknown)=>Number.isSafeInteger(v)&&Number(v)>0
function originalMatches(r:CarrierRequest,n:CarrierNative,head:string):boolean {const p=r.authority.registration;return !!n&&typeof n==='object'&&n.repo===r.repo&&n.repo_id===p.repo_id&&n.head_repo===r.repo&&n.head_repo_id===p.repo_id&&n.base_repo===r.repo&&n.base_repo_id===p.repo_id&&n.pr===r.pr&&n.author===p.author_login&&n.ref===r.original_ref&&n.head===head&&n.open===true&&n.protected===false}
function carrierMatches(r:CarrierRequest,n:CarrierNative,head:string,pr:number,requireOpen:boolean):boolean {const p=r.authority.registration;return !!n&&typeof n==='object'&&n.carrier_pr===pr&&n.carrier_author===p.builder_login&&n.carrier_repo===r.repo&&n.carrier_repo_id===p.repo_id&&n.carrier_head_repo===r.repo&&n.carrier_head_repo_id===p.repo_id&&n.carrier_base_repo===r.repo&&n.carrier_base_repo_id===p.repo_id&&n.carrier_base===r.original_ref&&n.carrier_ref===`refs/heads/${r.spec.branch}`&&n.carrier_ref!==r.original_ref&&n.carrier_head===head&&typeof n.carrier_open==='boolean'&&(!requireOpen||n.carrier_open===true)}
function executionMatches(r:CarrierRequest,event:OneshotResultEvent,p:CarrierExecution):boolean {const c=r.authority.registration;return p.request_id===r.id&&p.intake_id===event.intake_entry_id&&p.job_id===event.id&&p.source_sha===r.rejected_head&&p.materialized_source_sha===r.rejected_head
  &&p.publishing_base===r.spec.base&&p.candidate===event.head&&p.builder===c.builder_login&&p.build_status==='DONE'&&p.post_verified===true&&p.salvaged===false
  &&Number.isSafeInteger(p.max_tokens)&&p.max_tokens>=c.max_tokens&&Number.isSafeInteger(p.timeout_seconds)&&p.timeout_seconds>=c.timeout_seconds
  &&typeof p.endpoint==='string'&&c.endpoint.split(',').includes(p.endpoint)&&typeof p.model==='string'&&p.model.length>0
  &&p.queue_image_digest===c.queue_image_digest&&p.queue_source_revision===c.queue_source_revision}
/** Exact text equality excludes credentials, alternate origins, encoded forms, and empty delimiters. */
export function canonicalCarrierPrNumber(value:unknown,origin:string,repo:string):number|null {
  if(typeof value!=='string')return null
  const prefix=`${origin}/${repo}/pulls/`,suffix=value.startsWith(prefix)?value.slice(prefix.length):''
  const number=Number(suffix)
  return /^[1-9][0-9]*$/.test(suffix)&&boundedPositive(number)&&value===`${prefix}${number}`?number:null
}
function sourceRefMatches(r:CarrierRequest,ref:unknown):boolean {return canonicalCarrierPrNumber(ref,r.authority.registration.forgejo_origin,r.repo)===r.pr}
function producerBindingMatches(r:CarrierRequest,p:CarrierProducerRequest,receipt:CarrierAdoptionReceipt|CarrierRenewalReceipt):boolean {
  return !!receipt&&typeof receipt==='object'&&!Array.isArray(receipt)&&!!receipt.binding&&typeof receipt.binding==='object'&&!Array.isArray(receipt.binding)&&typeof receipt.id==='string'&&/^[A-Za-z0-9._-]{1,200}$/.test(receipt.id)&&receipt.durable===true&&receipt.producer_id===r.authority.registration.producer_id
    &&receipt.contract===r.authority.registration.producer_contract&&carrierDigest(receipt.binding)===carrierDigest(p)
}
function adoptionMatches(r:CarrierRequest,p:CarrierProducerRequest,a:CarrierAdoptionReceipt):boolean {
  return !!a&&typeof a==='object'&&!Array.isArray(a)&&a.schema==='taskboard.carrier-adoption.receipt.v1'&&producerBindingMatches(r,p,a)
    &&a.task_head===p.candidate&&['In Progress','Review'].includes(a.task_status)
}
function renewalMatches(r:CarrierRequest,p:CarrierProducerRequest,a:CarrierAdoptionReceipt,h:CarrierRenewalReceipt):boolean {
  return !!h&&typeof h==='object'&&!Array.isArray(h)&&h.schema==='taskboard.carrier-renewal.receipt.v1'&&producerBindingMatches(r,p,h)&&h.adoption_receipt_id===a.id
    &&typeof h.ci_ready==='boolean'&&h.ci_debt?.head===p.candidate&&h.ci_debt.state===(h.ci_ready?'satisfied':'pending')
    &&Array.isArray(h.ci_debt.required_gates)&&new Set(h.ci_debt.required_gates).size===h.ci_debt.required_gates.length
    &&carrierDigest([...h.ci_debt.required_gates].sort())===carrierDigest([...r.authority.registration.ci_gate_ids].sort())
    &&sourceRefMatches(r,h.source_ref)&&h.task_status==='Review'&&h.workflow_ready===true&&h.previous_cycles_preserved===true
    &&Array.isArray(h.review_requests)&&h.review_requests.length===2&&h.review_requests.every(v=>v&&typeof v==='object'&&!Array.isArray(v))&&new Set(h.review_requests.map(v=>v.id)).size===2
    &&['code-reviewer','security-auditor'].every(role=>h.review_requests.some(v=>v.role===role&&boundedPositive(v.id)&&boundedPositive(v.cycle)&&v.head===p.candidate&&['active','satisfied'].includes(v.status)))
    &&Array.isArray(h.approval_debt)&&h.approval_debt.length===2&&h.approval_debt.every(v=>v&&typeof v==='object'&&!Array.isArray(v))&&h.review_requests.every(q=>h.approval_debt.some(d=>d.role===q.role&&d.request_id===q.id&&d.head===p.candidate&&['pending','approved','request_changes'].includes(d.state)))
}
/** Results transfer to durable reconciliation debt before acknowledgement. No result field grants publication authority. */
export class CarrierResultController {
  constructor(readonly io:CarrierResultIO){if(![io.maxRecoveryEpisodes,io.maxQuarantineEvents].every(v=>Number.isSafeInteger(v)&&v>0&&v<=2147483647))throw Error('carrier_limits_invalid')}
  async quarantine(event:OneshotResultEvent,reason:string):Promise<{ack:boolean;outcome:string;detail:string}>{
    const id=carrierDigest([event.entryId,event.id,event.idempotency_key,reason])
    // A bounded terminal audit stream cannot latch when retention fills. Redis orders and trims atomically.
    const record=JSON.stringify({id,reason,key_hash:carrierDigest(event.idempotency_key??''),entry_id:/^[0-9]{1,20}-[0-9]{1,20}$/.test(event.entryId)?event.entryId:'invalid'})
    const entry=await this.io.store.redis.send('XADD',['taskboard:carrier:v1:quarantine','MAXLEN','=',this.io.maxQuarantineEvents,'*','record',record])
    if(!/^[0-9]{1,20}-[0-9]{1,20}$/.test(String(entry)))throw Error('carrier_quarantine_write_unverified')
    // The trusted callback deduplicates this stable event ID; no unbounded local notice keys are created.
    await this.io.controller.io.alert(id,`Carrier result quarantined: ${reason}; event ${id}`)
    return {ack:true,outcome:'quarantined',detail:reason}
  }
  async handle(event:OneshotResultEvent):Promise<{ack:boolean;outcome:string;detail:string}>{
    if(!isCarrierKey(event.idempotency_key)||!/^taskboard-fix:v1:[a-f0-9]{64}$/.test(event.idempotency_key!))return this.quarantine(event,'carrier_result_key_invalid')
    if(!/^[A-Za-z0-9._-]{1,200}$/.test(event.id)||!/^[0-9]{1,20}-[0-9]{1,20}$/.test(event.entryId))return this.quarantine(event,'carrier_result_identity_invalid')
    const id=event.idempotency_key!.slice('taskboard-fix:v1:'.length)
    let current:Awaited<ReturnType<RedisCarrierStore['byRequest']>>
    try {current=await this.io.store.byRequest(id)}catch(error){
      if(error instanceof CarrierStoreCorruption)return this.quarantine(event,'carrier_episode_invalid')
      throw error
    }
    if(!current)return this.quarantine(event,'carrier_request_unknown')
    const e=current.episode,round=e.rounds.at(-1)!,r=round.request,key=carrierEpisodeKey(e.repo,e.ref)
    if(r.id!==id||e.state!=='active'||['failed','parked','complete'].includes(round.state))return {ack:true,outcome:'ignored',detail:'carrier_generation_closed'}
    if(event.requester!==r.spec.requester||!/^[0-9]{1,20}-[0-9]{1,20}$/.test(round.intake_id??'')||event.intake_entry_id!==round.intake_id||!validCarrierRequest(r))return this.quarantine(event,'carrier_intake_mismatch')
    const status=normalizeOneshotStatus(event.status)
    if(isOneshotNonTerminalStatus(status)){
      if(round.result)return {ack:true,outcome:'waiting',detail:'carrier_result_retained'}
      const progress={status,job_id:event.id,entry_id:event.entryId,intake_entry_id:round.intake_id!,observed_at:this.io.controller.io.now()}
      if(round.progress?.status===status&&round.progress.job_id===event.id&&round.progress.entry_id===event.entryId)return {ack:true,outcome:'waiting',detail:'carrier_progress_retained'}
      const next=structuredClone(e);next.version++;next.rounds.at(-1)!.progress=progress
      if(!await this.io.store.cas(key,current.raw,next))return {ack:false,outcome:'retry',detail:'carrier_state_conflict'}
      return {ack:true,outcome:'waiting',detail:'carrier_progress_retained'}
    }
    if(round.result){if(carrierDigest(round.result)!==carrierDigest(this.resultData(event)))return this.quarantine(event,'carrier_result_conflict');return {ack:false,outcome:'retained',detail:'carrier_recovery_pending'}}
    const next=structuredClone(e),latest=next.rounds.at(-1)!
    latest.result=this.resultData(event);next.version++
    if(status==='done'){
      if(!/^[a-f0-9]{40}$/.test(event.head??'')||event.source_sha!==r.rejected_head||event.publishing_base!==r.spec.base||!this.carrierNumber(event.pr,r))return this.quarantine(event,'carrier_done_binding_missing')
      latest.state='result_seen'
    }else if((ONESHOT_TERMINAL_STATUSES as readonly string[]).includes(status)&&status!=='cancelled'){
      if(!await this.io.executionClosed(r,round.intake_id!)){latest.state='parked';next.state='parked';latest.reason='carrier_execution_stop_unproven';next.alert=this.alert(next,latest.reason)}
      else {latest.state='failed';next.failed_rounds++;if(next.failed_rounds>=r.authority.registration.round_limit){next.state='limited';next.alert=this.alert(next,'carrier_round_limit')}}
    }else {latest.state='parked';next.state='parked';latest.reason=status==='cancelled'?'carrier_cancelled_execution_unproven':'carrier_status_unknown';next.alert=this.alert(next,latest.reason)}
    if(!await this.io.store.cas(key,current.raw,next))return {ack:false,outcome:'retry',detail:'carrier_state_conflict'}
    return {ack:status!=='done',outcome:'retained',detail:latest.state}
  }
  private resultData(e:OneshotResultEvent):Record<string,unknown>{
    const normalized=normalizeOneshotStatus(e.status),status=(ONESHOT_TERMINAL_STATUSES as readonly string[]).includes(normalized)||isOneshotNonTerminalStatus(normalized)?normalized:'unknown'
    return Object.fromEntries(Object.entries({id:e.id,status,intake_entry_id:e.intake_entry_id,requester:e.requester,idempotency_key:e.idempotency_key,
      ...(status==='done'?{head:e.head,pr:e.pr,source_sha:e.source_sha,publishing_base:e.publishing_base}:{})}).filter(([,v])=>v!==undefined))
  }
  private alert(e:CarrierEpisode,reason:string){return {id:carrierDigest([e.id,reason]),reason,delivered:false}}
  private carrierNumber(pr:unknown,r:CarrierRequest):number|null {return canonicalCarrierPrNumber(pr,r.authority.registration.forgejo_origin,r.repo)}
  private async authority(r:CarrierRequest):Promise<'current'|'unavailable'|'changed'>{
    const route=await this.io.controller.io.authority(r.repo,r.original_ref)
    if(route.kind==='unknown'&&route.reason==='carrier_registry_unavailable'){
      await this.io.controller.notice(carrierDigest([r.id,'carrier_registry_unavailable']),'Carrier registry read is unavailable; pending work will retry.')
      return 'unavailable'
    }
    return route.kind==='selected'&&carrierDigest(route.authority)===carrierDigest(r.authority)&&admissionMatches(r.authority,await this.io.controller.io.admission(r.authority))?'current':'changed'
  }
  private async current(key:string,c:{raw:string;episode:CarrierEpisode},r:CarrierRequest):Promise<boolean>{
    if(!validCarrierRequest(r)){await this.io.controller.park(key,c,'carrier_request_invalid');return false}
    const authority=await this.authority(r)
    if(authority==='current')return true
    if(authority==='changed')await this.io.controller.park(key,c,'carrier_custody_changed')
    return false
  }
  async reviewChanges(key:string,head:string):Promise<void>{
    const c=await this.io.store.read(key),last=c?.episode.rounds.at(-1)
    if(!c||last?.state!=='complete'||last.intent?.candidate!==head)return
    const e=structuredClone(c.episode);e.version++;e.rounds.at(-1)!.state='failed';e.failed_rounds++;e.state='active'
    if(e.failed_rounds>=last.request.authority.registration.round_limit){e.state='limited';e.alert=this.alert(e,'carrier_round_limit')}
    await this.io.store.cas(key,c.raw,e)
  }
  async sweep():Promise<void>{
    const page=await this.io.store.inventory(this.io.maxRecoveryEpisodes)
    if(page.total>this.io.maxRecoveryEpisodes){
      try {await this.io.controller.notice(carrierDigest(['carrier_recovery_backlog']),'Carrier recovery backlog exceeds one page; bounded pages continue in order.')}
      catch {} // Index debt remains durable. A failed alert cannot block page processing.
    }
    for(const key of page.keys){
      try {await this.reconcile(key);await this.io.controller.alerts(key)}
      catch {
        try {await this.io.controller.notice(carrierDigest([key,'carrier_recovery_pending']),'Carrier recovery retains pending work; a trusted read or write did not settle.')}
        catch {} // Keep recovery debt and continue other independent episodes.
      }
    }
  }
  private async queued(key:string,c:{raw:string;episode:CarrierEpisode}):Promise<void>{
    const round=c.episode.rounds.at(-1)!,r=round.request,now=this.io.controller.io.now()
    // The signed launch bound is the queue margin. Retry notices never reset acceptance time.
    const deadline=Number(round.queued_at)+(r.authority.registration.timeout_seconds+r.authority.registration.launch_timeout_seconds)*1000
    if(!Number.isSafeInteger(round.queued_at)||Number(round.queued_at)<=0||!Number.isSafeInteger(deadline)||!Number.isSafeInteger(now)||now<=0||!/^[0-9]{1,20}-[0-9]{1,20}$/.test(round.intake_id??'')){
      await this.io.controller.notice(carrierDigest([r.id,'carrier_queue_deadline_invalid']),'Carrier queue deadline is unverified; generation debt remains pending.');return
    }
    if(now<=deadline)return
    await this.io.controller.notice(carrierDigest([r.id,'carrier_result_overdue']),'Carrier result deadline passed; pending execution requires trusted closure proof.')
    if(!await this.io.executionClosed(r,round.intake_id!))return
    const next=structuredClone(c.episode),last=next.rounds.at(-1)!
    next.version++;last.state='failed';last.reason='carrier_result_missing';next.failed_rounds++
    if(next.failed_rounds>=r.authority.registration.round_limit){next.state='limited';next.alert=this.alert(next,'carrier_round_limit')}
    await this.io.store.cas(key,c.raw,next)
  }
  async reconcile(key:string):Promise<void>{
    const c=await this.io.store.read(key);if(!c||c.episode.state!=='active')return
    const round=c.episode.rounds.at(-1);if(!round)return
    const r=round.request
    if(!await this.current(key,c,r))return
    if(round.state==='reserved'){await this.io.controller.enqueue(key,c);return}
    if(round.state==='queued'){await this.queued(key,c);return}
    if(!['result_seen','promotion_intent','promoted','handoff_pending'].includes(round.state))return
    if(await this.io.controller.io.authorBusy(r.authority))return
    const event={...round.result,entryId:''} as OneshotResultEvent,carrierPr=this.carrierNumber(event.pr,r)
    if(!carrierPr){await this.io.controller.park(key,c,'carrier_native_target_invalid');return}
    const candidate=String(event.head),native=await this.io.native(r,carrierPr)
    // Inspect a persisted intent before applying the original-old-head predicate.
    let intent=round.intent as CarrierPromotionIntent|undefined
    if(!intent){
      if(!originalMatches(r,native,r.rejected_head)||!carrierMatches(r,native,candidate,carrierPr,true)){await this.io.controller.park(key,c,'carrier_native_custody_invalid');return}
      if(!executionMatches(r,event,await this.io.execution(r,event))){await this.io.controller.park(key,c,'carrier_execution_unverified');return}
      const proof=await this.io.proof(r,candidate)
      if(!/^[a-f0-9]{64}$/.test(proof.identity)){await this.io.controller.park(key,c,'carrier_proof_invalid');return}
      intent={schema:'taskboard.carrier-promotion.intent.v1',id:carrierDigest([r.id,candidate,proof.identity]),request_id:r.id,repo:r.repo,ref:r.original_ref,old_head:r.rejected_head,candidate,carrier_pr:carrierPr,authority_sha256:carrierDigest(r.authority),proof_sha256:proof.identity}
      const e=structuredClone(c.episode);e.version++;e.rounds.at(-1)!.intent=intent;e.rounds.at(-1)!.state='promotion_intent'
      await this.io.store.cas(key,c.raw,e);return
    }
    if(intent.request_id!==r.id||intent.candidate!==candidate||intent.old_head!==r.rejected_head||intent.ref!==r.original_ref||intent.repo!==r.repo||intent.authority_sha256!==carrierDigest(r.authority)){
      await this.io.controller.park(key,c,'carrier_intent_invalid');return
    }
    if(!originalMatches(r,native,native.head)||![intent.old_head,candidate].includes(native.head)){await this.io.controller.park(key,c,'carrier_native_head_conflict');return}
    const remote=await this.io.remote(r,candidate)
    if(round.state==='promotion_intent'){
      if(remote===intent.old_head){
        if(!originalMatches(r,native,intent.old_head)||!carrierMatches(r,native,candidate,carrierPr,true)){await this.io.controller.park(key,c,'carrier_prepublication_custody_invalid');return}
        if(!await this.current(key,c,r))return
        const freshProof=await this.io.proof(r,candidate)
        if(freshProof.identity!==intent.proof_sha256){await this.io.controller.park(key,c,'carrier_proof_changed');return}
        await this.io.publish(r,intent)
        return // A new native observation proves publication, including after a lost reply.
      }
      if(remote!==candidate){await this.io.controller.park(key,c,'carrier_remote_head_conflict');return}
      if(native.head!==candidate)return // API/ref propagation disagreement retains debt and never repeats a write.
      if(!originalMatches(r,native,candidate)||!carrierMatches(r,native,candidate,carrierPr,false)){await this.io.controller.park(key,c,'carrier_adoption_custody_invalid');return}
      const e=structuredClone(c.episode);e.version++;e.rounds.at(-1)!.state='promoted';await this.io.store.cas(key,c.raw,e);return
    }
    if(remote!==candidate||!originalMatches(r,native,candidate)||!carrierMatches(r,native,candidate,carrierPr,false)){await this.io.controller.park(key,c,'carrier_promoted_binding_changed');return}
    const expectedProducerRequest:CarrierProducerRequest={schema:'taskboard.carrier-producer.request.v1',id:carrierDigest([r.id,round.intake_id,intent.id,'producer']),carrier_request_id:r.id,
      intake_entry_id:round.intake_id!,queue_job_id:String(round.result!.id),intent_id:intent.id,task:r.task,repo:r.repo,repo_id:r.authority.registration.repo_id,pr:r.pr,
      old_head:r.rejected_head,candidate,authority:r.authority,promotion_proof_sha256:intent.proof_sha256}
    const producerRequest=round.producer_request as CarrierProducerRequest|undefined
    if(!producerRequest){
      const e=structuredClone(c.episode);e.version++;e.rounds.at(-1)!.producer_request=expectedProducerRequest;e.rounds.at(-1)!.state='handoff_pending'
      await this.io.store.cas(key,c.raw,e);return
    }
    if(carrierDigest(producerRequest)!==carrierDigest(expectedProducerRequest)){await this.io.controller.park(key,c,'carrier_producer_intent_invalid');return}
    let adoption=round.adoption as CarrierAdoptionReceipt|undefined
    if(!adoption){
      const reply=await this.io.producer.adopt(producerRequest)
      if(!reply||typeof reply!=='object'||!['unavailable','pending','conflict','receipt'].includes(reply.kind)){await this.io.controller.park(key,c,'carrier_producer_adoption_invalid');return}
      if(reply.kind==='unavailable'||reply.kind==='pending')return
      if(reply.kind==='conflict'){await this.io.controller.park(key,c,'carrier_producer_adoption_conflict');return}
      adoption=reply.receipt
      if(!adoptionMatches(r,producerRequest,adoption)||!await this.io.producer.verify(producerRequest,adoption)){
        await this.io.controller.park(key,c,'carrier_producer_adoption_invalid');return
      }
      const e=structuredClone(c.episode);e.version++;e.rounds.at(-1)!.adoption=adoption;await this.io.store.cas(key,c.raw,e);return
    }
    if(!adoptionMatches(r,producerRequest,adoption)||!await this.io.producer.verify(producerRequest,adoption)){await this.io.controller.park(key,c,'carrier_producer_adoption_invalid');return}
    let renewal=round.renewal as CarrierRenewalReceipt|undefined
    if(!renewal){
      const reply=await this.io.producer.renew(producerRequest,adoption)
      if(!reply||typeof reply!=='object'||!['unavailable','pending','conflict','receipt'].includes(reply.kind)){await this.io.controller.park(key,c,'carrier_producer_renewal_invalid');return}
      if(reply.kind==='unavailable'||reply.kind==='pending')return
      if(reply.kind==='conflict'){await this.io.controller.park(key,c,'carrier_producer_renewal_conflict');return}
      renewal=reply.receipt
      if(!renewalMatches(r,producerRequest,adoption,renewal)||!await this.io.producer.verify(producerRequest,renewal)){
        await this.io.controller.park(key,c,'carrier_producer_renewal_invalid');return
      }
      const e=structuredClone(c.episode);e.version++;e.rounds.at(-1)!.renewal=renewal;await this.io.store.cas(key,c.raw,e);return
    }
    if(!renewalMatches(r,producerRequest,adoption,renewal)||!await this.io.producer.verify(producerRequest,renewal)){
      await this.io.controller.park(key,c,'carrier_producer_renewal_invalid');return
    }
    const e=structuredClone(c.episode),latest=e.rounds.at(-1)!
    if(!latest.carrier_closed){
      if(!await this.current(key,c,r))return
      await this.io.closeCarrier(r,carrierPr,carrierDigest([intent.id,'close']))
      latest.carrier_closed=true
    }
    e.version++;latest.state='complete';e.state='complete'
    // This completes producer handoff only. Approval debt and release gates remain separate.
    await this.io.store.cas(key,c.raw,e)

  }
}

/** Select one repair route before the existing direct-author callback. The read API has independent custody. */
export function createCarrierFlowAdapter(results:CarrierResultController,readApi:Api):CarrierFlowAdapter {
  return {sweep:()=>results.sweep(),reconcile:async(target:ReleaseTarget,pr:any,policy:ReleasePolicy)=>{
    const ref=typeof pr.head?.ref==='string'?`refs/heads/${pr.head.ref}`:''
    const controller=results.io.controller
    try {
      if(!await controller.selected(target.repo,ref))return 'unselected'
      const current=await results.io.store.read(carrierEpisodeKey(target.repo,ref))
      if(current?.episode.state==='parked'||current?.episode.state==='limited')return 'handled'
      const currentReviews=decisiveReviews(await listAll(readApi,`/repos/${target.repo}/pulls/${target.pr}/reviews`,policy))
        .filter(v=>v.commit_id===pr.head?.sha&&v.official===true&&v.stale!==true&&!v.dismissed&&v.user?.login!==pr.user?.login&&v.user?.login!==policy.actor)
      const changes=currentReviews.filter(v=>v.state==='REQUEST_CHANGES')
      if(changes.some(v=>![...policy.reviewers.code,...policy.reviewers.security].includes(v.user?.login)||v.user?.login===pr.user?.login||v.user?.login===policy.actor)){
        if(current)await controller.park(carrierEpisodeKey(target.repo,ref),current,'carrier_reviewer_unknown')
        else await controller.io.alert(carrierDigest([target.repo,target.pr,'carrier_reviewer_unknown']),'Carrier repair has an unregistered review identity; no fix was dispatched.')
        return 'handled'
      }
      if(changes.length){
        const code=currentReviews.find(v=>policy.reviewers.code.includes(v.user?.login)&&['APPROVED','REQUEST_CHANGES'].includes(v.state))
        const security=currentReviews.find(v=>policy.reviewers.security.includes(v.user?.login)&&['APPROVED','REQUEST_CHANGES'].includes(v.state))
        if(!code||!security||code.user.login===security.user.login){
          if(controller.io.now()-target.requested_at>policy.pending_stall_ms)await controller.io.alert(carrierDigest([target.repo,target.pr,pr.head.sha,'carrier_reviews_pending']),'Carrier repair waits for distinct current-head CR and SA verdicts.')
          return 'handled'
        }
        await results.reviewChanges(carrierEpisodeKey(target.repo,ref),pr.head.sha)
        await controller.request({task:target.task,repo:target.repo,pr:target.pr,ref,head:pr.head.sha,reviews:changes.map(v=>({id:v.id,body:typeof v.body==='string'?v.body:''}))})
        return 'handled'
      }
      return current?.episode.state==='complete'?'adopted':'handled'
    }catch{
      await controller.io.alert(carrierDigest([target.repo,target.pr,'carrier_route_pending']),'Carrier route remains pending; direct author fallback is held.')
      return 'handled'
    }
  }}
}

import {carrierProofPolicySha256,proveCarrierCandidate,promoteCarrierCandidate,createCarrierPromotionIntent,readCarrierRemoteHead,
  type CarrierProofPolicy,type CarrierScanner,type CarrierProofInput,type CarrierProofBinding} from './taskboard_carrier_proof.ts'
/** Host context is separately registered. It supplies no ambient worker or merge credential fallback. */
export function createCarrierProofBridge(input:{controller:CarrierFixController;store:RedisCarrierStore;native:CarrierResultIO['native'];
  context(request:CarrierRequest):Promise<{publisher_id:string;policy:CarrierProofPolicy;hostGitDir:string;scanner:CarrierScanner}>}):Pick<CarrierResultIO,'proof'|'publish'|'remote'> {
  const prepare=async(r:CarrierRequest,candidate:string):Promise<CarrierProofInput>=>{
    if(!validCarrierRequest(r))throw Error('carrier_request_invalid')
    const c=await input.store.byRequest(r.id),round=c?.episode.rounds.at(-1)
    if(!round||round.request.id!==r.id||carrierDigest(round.request)!==carrierDigest(r)||round.result?.head!==candidate)throw Error('carrier_proof_request_unbound')
    const context=await input.context(r),reg=r.authority.registration
    if(context.publisher_id!==reg.publisher_id||carrierProofPolicySha256(context.policy)!==reg.proof_policy_sha256
      ||context.policy.scannerId!==reg.scanner_id||context.policy.scannerRevision!==reg.scanner_revision
      ||context.policy.authors.some(v=>v.name!==reg.builder_login)||context.policy.committers.some(v=>v.name!==reg.builder_login)
      ||context.policy.allowedPaths.some(v=>!reg.allowed_paths.some(p=>p.endsWith('/')?(v.path===p.slice(0,-1)||v.path.startsWith(p)):(v.path===p&&!v.recursive))))throw Error('carrier_proof_context_invalid')
    const binding:CarrierProofBinding={requestId:r.id,repository:r.repo,featureRef:r.original_ref,carrierRef:`refs/heads/${r.spec.branch}`,rejectedHead:r.rejected_head,candidateHead:candidate,
      registrationId:reg.carrier_id,registrationRevision:String(reg.registration_revision),policyRevision:String(r.authority.policy_revision),policySha256:reg.proof_policy_sha256}
    const assertCurrent=async(b:Readonly<CarrierProofBinding>)=>{
      if(carrierDigest(b)!==carrierDigest(binding))throw Error('carrier_proof_binding_changed')
      const route=await input.controller.io.authority(r.repo,r.original_ref)
      if(route.kind!=='selected'||carrierDigest(route.authority)!==carrierDigest(r.authority)||!admissionMatches(r.authority,await input.controller.io.admission(r.authority))||await input.controller.io.authorBusy(r.authority))throw Error('carrier_proof_authority_changed')
      const fresh=await input.store.byRequest(r.id),latest=fresh?.episode.rounds.at(-1)
      if(!fresh||fresh.episode.state!=='active'||latest?.request.id!==r.id||!latest.result||latest.result.head!==candidate)throw Error('carrier_proof_generation_closed')
      const number=canonicalCarrierPrNumber(latest.result.pr,reg.forgejo_origin,r.repo)
      if(number===null)throw Error('carrier_native_target_invalid')
      const n=await input.native(r,number)
      if(!originalMatches(r,n,n.head)||![r.rejected_head,candidate].includes(n.head)||!carrierMatches(r,n,candidate,number,false))throw Error('carrier_proof_native_invalid')
    }
    return {binding,policy:context.policy,hostGitDir:context.hostGitDir,scanner:context.scanner,authority:{assertCurrent}}
  }
  return {
    proof:async(r,candidate)=>{const proof=await proveCarrierCandidate(await prepare(r,candidate));return {identity:proof.proofSha256}},
    remote:async(r,candidate)=>readCarrierRemoteHead(await prepare(r,candidate)),
    publish:async(r,intent)=>{
      const context=await prepare(r,intent.candidate),proof=await proveCarrierCandidate(context)
      if(proof.proofSha256!==intent.proof_sha256)throw Error('carrier_intent_proof_changed')
      const nativeIntent=createCarrierPromotionIntent({intentId:intent.id,proof})
      await promoteCarrierCandidate({...context,intent:nativeIntent,adapter:{
        assertPersisted:async(value)=>{const c=await input.store.byRequest(r.id),last=c?.episode.rounds.at(-1)
          if(c?.episode.state!=='active'||last?.state!=='promotion_intent'||carrierDigest(last.intent)!==carrierDigest(intent)
            ||value.intentId!==intent.id||value.proofSha256!==intent.proof_sha256||carrierDigest(value.binding)!==carrierDigest(context.binding))throw Error('carrier_promotion_intent_missing')},
        isProtectedRef:async()=>{const n=await input.native(r,intent.carrier_pr);return n.protected},
        readOriginalPrHead:async()=>{const n=await input.native(r,intent.carrier_pr);if(!originalMatches(r,n,n.head))throw Error('carrier_native_custody_invalid');return n.head},
      }})
    },
  }
}
