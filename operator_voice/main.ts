import { parseArgs } from 'node:util'
import { chmodSync, mkdirSync, readFileSync, writeFileSync } from 'node:fs'
import { dirname } from 'node:path'
import { randomUUID } from 'node:crypto'
import { A2AChannel } from '../src/transport/a2a-channel.ts'
import { materializeDeploymentEnv } from '../deployment_contract.ts'
import { openLiveConfig } from '../src/runtime/live_config_bootstrap.ts'
import { bindDirectRequester, canonicalJson } from '../src/runtime/runtime_config_plane.ts'
import { VoiceAuthentication } from './auth.ts'
import { VoiceContext } from './context.ts'
import { VoiceConversation } from './conversation.ts'
import { VoiceCallbacks, VoiceFleet } from './fleet.ts'
import { VoiceMedia, VoiceSpeech } from './media.ts'
import { VoicePhone } from './phone.ts'
import { policySecretPaths,voicePolicySchema, privateText, VoiceError,VOICE_POLICY_KEY } from './policy.ts'
import { VoiceStore } from './store.ts'
import { backupCommand, snapshot } from './backup.ts'
import { materialize } from './materialize.ts'
import { dialplan, deploymentSchema, renderCompose } from './deployment.ts'
import { setTimeout as delay } from 'node:timers/promises'
import {reconcileRequests,pruneVoiceState} from './maintenance.ts'

export {VOICE_POLICY_KEY} from './policy.ts'

/** Start one enrolled persistent agent. The bootstrap contains references, not runtime policy. */
export async function startVoice(bootstrap: string, state: string) {
  process.umask(0o077)
  const live = openLiveConfig(bootstrap,{requireLiveSourceObservation:true})
  let identity: string | null = null
  let transport: string | null = null
  const read = async () => {
    const result = await live.resolver.config({requester:bindDirectRequester(live.requesterId),key:VOICE_POLICY_KEY})
    if(!result.found || result.stale || result.fallback || result.migration_mode!=='store')throw new VoiceError('voice_live_policy_required')
    const policy=voicePolicySchema.parse(result.value)
    if(policySecretPaths(policy).some(path=>!path.startsWith(dirname(bootstrap)+'/'))||!policy.bus.inboxDbPath.startsWith(dirname(state)+'/')||policy.bus.inboxDbPath===state)throw new VoiceError('voice_secret_or_inbox_mount_invalid')
    if(policy.agentId!==live.requesterId || (identity && policy.agentId!==identity))throw new VoiceError('voice_identity_mismatch')
    const next=canonicalJson({bus:policy.bus,hostId:policy.hostId,listen:policy.listen,ari:{url:policy.ari.url,usernameFile:policy.ari.usernameFile,passwordFile:policy.ari.passwordFile,application:policy.ari.application,mediaClient:policy.ari.mediaClient,channelPrefix:policy.ari.channelPrefix,context:policy.ari.context,extension:policy.ari.extension,operatorId:policy.ari.operatorId}})
    if(transport && transport!==next)throw new VoiceError('voice_transport_reenrollment_required')
    identity=policy.agentId;transport=next
    return policy
  }
  const policy=await read()
  // The existing deployment adapter verifies the dev endpoint pair and sentinel namespace.
  const env=materializeDeploymentEnv({NATS_URL:policy.bus.natsUrl,REDIS_URL:policy.bus.redisUrl},{deploymentId:policy.environment,hostId:policy.hostId})
  const variable = (suffix:string) => 'A2A_' + suffix
  const namespace={stream:variable('STREAM'),prefix:variable('SUBJECT_PREFIX'),topicsKeyPrefix:variable('TOPICS_KEY_PREFIX'),secretKeyPrefix:variable('SECRET_KEY_PREFIX'),pubkeyKeyPrefix:variable('PUBKEY_KEY_PREFIX'),directEncCapKeyPrefix:variable('DIRECT_ENC_CAP_KEY_PREFIX'),peerProtocolKeyPrefix:variable('PEER_PROTOCOL_KEY_PREFIX'),presenceKeyPrefix:variable('PRESENCE_KEY_PREFIX')}
  if(Object.entries(namespace).some(([key,name])=>(policy.bus as any)[key]!==env[name]))throw new VoiceError('voice_bus_namespace_mismatch')
  Object.assign(process.env,env)
  mkdirSync(dirname(state),{recursive:true,mode:0o700})
  chmodSync(dirname(state),0o700)
  const store=new VoiceStore(state,policy.storage.busyTimeoutMs);store.recover()
  const context=new VoiceContext(read)
  let fleet:VoiceFleet
  const channel=new A2AChannel(async(body,attrs)=>fleet.receive(body,attrs),{
    ...policy.bus,agentId:policy.agentId,enabled:true,devNoAuth:false,transportAuth:'creds',sigAlg:'ed25519',
    toolOnly:false,directEncryption:'required',beforeDirectReceive:async()=>{await read()},
    genId:()=>fleet?.envelopeId??randomUUID(),runtimeKind:'operator-voice',featureTokens:['operator.voice.v1'],
  })
  fleet=new VoiceFleet(store,read,channel,async(operator,work)=>{await context.task(operator,work)})
  const conversation=new VoiceConversation(store,read,fleet,context)
  const speech=new VoiceSpeech(read)
  const auth=new VoiceAuthentication(store,read)
  const phone=new VoicePhone(store,read,auth,conversation,speech)
  const callbacks=new VoiceCallbacks(store,read,phone,Date.now,async(operator,work)=>{await context.task(operator,work)})
  await channel.start()
  void phone.run(policy.ari.reconnectMs).catch(()=>store.audit('phone_service_unavailable',policy.agentId,Date.now()))
  type SocketState={media:VoiceMedia|null;chain:Promise<void>}
  const tls=policy.listen.certificateFile?{cert:await privateText(policy.listen.certificateFile),key:await privateText(policy.listen.keyFile!)}:undefined
  const server=Bun.serve<SocketState>({
    hostname:policy.listen.host,port:policy.listen.port,tls,maxRequestBodySize:policy.media.maxAudioBytes,
    async fetch(request,server){
      const path=new URL(request.url).pathname
      if(request.method==='GET' && path==='/healthz')return Response.json({status:'alive'})
      if(request.method==='GET' && path==='/readyz'){
        try{await read();if(!channel.isStarted()||!phone.connected())throw new VoiceError('voice_dependency_not_ready');return Response.json({status:'ready'})}
        catch{return Response.json({status:'not-ready'},{status:503})}
      }
      if(request.method!=='GET'||path!=='/media'||!(await phone.mediaAuthorized(request.headers.get('authorization'))))return new Response(null,{status:404})
      if(!request.headers.get('sec-websocket-protocol')?.split(',').map(x=>x.trim()).includes('media'))return new Response(null,{status:400})
      if(server.upgrade(request,{headers:{'Sec-WebSocket-Protocol':'media'},data:{media:null,chain:Promise.resolve()}}))return
      return new Response(null,{status:400})
    },
    websocket:{
      maxPayloadLength:policy.media.maxAudioBytes,
      message(socket,message){
        socket.data.chain=socket.data.chain.then(async()=>{
          if(typeof message==='string'){
            const event=JSON.parse(message)
            if(event.event==='MEDIA_START'){
              if(socket.data.media||event.format!==policy.media.format)throw new VoiceError('voice_media_start_invalid')
              socket.data.media=await phone.attach(event.channel_id,socket)
            }else socket.data.media?.control(event)
          }else{
            if(!socket.data.media)throw new VoiceError('voice_media_start_required')
            await socket.data.media.audio(new Uint8Array(message))
          }
        }).catch(()=>{socket.close(1008)})
      },
      close(socket){socket.data.media?.close()},
    },
  })
  let stopped=false
  const shutdown=new AbortController()
  let lastBackup=0
  const maintenance=(async()=>{
    while(!stopped){
      let interval=policy.limits.pollMs
      try{const active=await read();interval=active.limits.pollMs;reconcileRequests(store,active,Date.now());await phone.refresh();await callbacks.tick();await fleet.publishDecisions()
        const calls=(store.db.query('SELECT count(*) AS n FROM calls WHERE closed=0').get() as {n:number}).n
        if(!calls&&Date.now()-lastBackup>=active.storage.backupIntervalMs){
          const child=Bun.spawn(backupCommand(process.execPath,import.meta.path,state,active),{stdout:'ignore',stderr:'ignore'})
          if(await child.exited!==0)throw new VoiceError('voice_backup_failed')
          lastBackup=Date.now();store.audit('backup_verified',active.agentId,lastBackup);pruneVoiceState(store,active,lastBackup)
        }
      }
      catch{store.auditRepeated('maintenance_dependency_unavailable',policy.agentId,Date.now())}
      await delay(interval,undefined,{signal:shutdown.signal}).catch(()=>{})
    }
  })()
  const stop=async()=>{stopped=true;shutdown.abort();phone.stop();server.stop(true);await channel.stop();await maintenance;store.close();live.close()}
  return {server,stop,store,channel}
}

if(import.meta.main){
  const {values}=parseArgs({options:{bootstrap:{type:'string'},state:{type:'string'},snapshot:{type:'boolean'},destination:{type:'string'},'busy-timeout':{type:'string'},retention:{type:'string'},materialize:{type:'boolean'},input:{type:'string'},'input-owner':{type:'string'},'identity-root':{type:'string'},'state-root':{type:'string'},'backup-root':{type:'string'},probe:{type:'string'},'probe-timeout':{type:'string'},'ca-file':{type:'string'},render:{type:'boolean'},output:{type:'string'}},strict:true})
  if(values.probe){
    const timeout=Number(values['probe-timeout']);if(!Number.isSafeInteger(timeout)||timeout<=0||timeout>2_147_483_647)process.exit(1)
    const tls=values['ca-file']?{ca:await privateText(values['ca-file'])}:undefined
    try{const response=await fetch(values.probe,{redirect:'error',signal:AbortSignal.timeout(timeout),tls});process.exit(response.status===200&&(await response.json() as any).status==='ready'?0:1)}catch{process.exit(1)}
  }
  if(values.render){
    if(!values.input||!values.output)throw new VoiceError('voice_render_arguments_required')
    process.umask(0o077);const deployment=deploymentSchema.parse(JSON.parse(readFileSync(values.input,'utf8')))
    writeFileSync(values.output,JSON.stringify(renderCompose(deployment),null,2),{mode:0o600,flag:'wx'})
    writeFileSync(values.output+'.dialplan',dialplan(deployment.policy),{mode:0o600,flag:'wx'});process.exit(0)
  }
  if(values.materialize){
    const owner=Number(values['input-owner']);if(!values.input||!values['identity-root']||!values['state-root']||!values['backup-root']||!Number.isSafeInteger(owner)||owner<0)throw new VoiceError('voice_materialization_arguments_required')
    await materialize(values.input,owner,{identity:values['identity-root'],state:values['state-root'],backup:values['backup-root']});process.exit(0)
  }
  if(values.snapshot){
    if(!values.state||!values.destination||!values['busy-timeout']||!values.retention)throw new VoiceError('voice_backup_arguments_required')
    process.umask(0o077);console.log(JSON.stringify(snapshot(values.state,values.destination,Number(values['busy-timeout']),Number(values.retention))));process.exit(0)
  }
  if(!values.bootstrap||!values.state)throw new VoiceError('voice_bootstrap_and_state_required')
  startVoice(values.bootstrap,values.state).then(runtime=>{
    for(const signal of ['SIGINT','SIGTERM'] as const)process.once(signal,()=>{void runtime.stop().then(()=>process.exit(0))})
  }).catch(()=>{console.error(JSON.stringify({event:'operator_voice_start_refused'}));process.exitCode=1})
}
