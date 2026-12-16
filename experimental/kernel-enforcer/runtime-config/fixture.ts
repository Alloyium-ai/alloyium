// SPDX-License-Identifier: AGPL-3.0-only
// Developer acceptance only. This binary never enters the production image.
import { RedisClient } from 'bun'
import { writeFile, mkdir } from 'node:fs/promises'
import { join } from 'node:path'
import { FileProjectionConsumerStateStore } from '../../../src/runtime/runtime_config_consumer.ts'
import { Ed25519ProjectionSigner, Ed25519ProjectionVerifier, RedisRuntimeConfigProjection } from '../../../src/runtime/runtime_config_projection.ts'
import { signSourceObservation, sourceObservationKey } from '../../../src/runtime/runtime_config_source_observation.ts'
import type { RuntimeConfigSnapshot } from '../../../src/runtime/runtime_config_plane.ts'
import { SUBJECT, TARGET, SETTINGS_KEY, DEPLOYMENT_KEY } from './adapter.ts'

async function main() {
 const data=process.env.FIXTURE_DATA!,redisURL=process.env.FIXTURE_REDIS_URL!,listen=process.env.FIXTURE_CONTROL_LISTEN!
 const u=new URL(redisURL)
 if (!data?.startsWith('/acceptance/') || u.hostname!=='127.0.0.1' || u.protocol!=='redis:' || Number(u.port)<20000 || Number(u.port)===16379) throw new Error('disposable_fixture_required')
 const config=JSON.parse(await Bun.file(join(data,'public-config.json')).text())
 const dir=join(data,'live-config');await mkdir(dir,{recursive:true,mode:0o700})
 const pair=await crypto.subtle.generateKey({name:'Ed25519'},true,['sign','verify']) as CryptoKeyPair
 const signer=new Ed25519ProjectionSigner('synthetic-fixture',pair.privateKey)
 const verifier=new Ed25519ProjectionVerifier(new Map([['synthetic-fixture',pair.publicKey]]))
 const redis=new RedisClient(redisURL)
 const now=new Date().toISOString()
 const provenance={actor_id:'synthetic-fixture',reason:'Disposable developer acceptance',recorded_at:now}
 const snapshot:RuntimeConfigSnapshot={schema:'alloyium.runtime-config.v1',deployment_id:'dev',revision:1,parent_revision:null,committed_at:now,publication:{actor_id:'synthetic-fixture',reason:'Disposable signed config acceptance',request_id:crypto.randomUUID(),artifact_digests:{'agentgate-control-image':'a'.repeat(64)},source_commit:'b'.repeat(40)},freshness:{authorization_stale_after_ms:30000,configuration_stale_after_ms:60000},migration:{project_registry:'store',surfaces:{}},projects:[],acl_rules:[],config:[
  {entry_id:'agentgate-settings',key:SETTINGS_KEY,subject_pattern:SUBJECT,target_pattern:TARGET,provenance,value:{schema:'agentgate.control.settings.v1',public_url:config.url,oidc_issuer:config.issuer,oidc_client_id:config.client_id,group_roles:{admins:['admin'],editors:['editor'],viewers:['viewer'],approvers:['approver'],auditors:['auditor']},listen,session_seconds:1800}},
  {entry_id:'agentgate-deployment',key:DEPLOYMENT_KEY,subject_pattern:SUBJECT,target_pattern:TARGET,provenance,value:{schema:'agentgate.control.deployment.v1',image_artifact:'agentgate-control-image',host_bind:'127.0.0.1',host_port:8930,volume_name:'agentgate-fixture-data'}},
 ]}
 const files={trust_file:join(dir,'trust.json'),state_file:join(dir,'state.json'),state_key_file:join(dir,'state.key'),anchor_file:join(dir,'anchor.json'),anchor_key_file:join(dir,'anchor.key')}
 await writeFile(files.trust_file,JSON.stringify({schema:'alloyium.runtime-config.trust.v1',projection_writers:{'synthetic-fixture':Buffer.from(await crypto.subtle.exportKey('raw',pair.publicKey)).toString('base64')},admin_issuers:{},admin_max_clock_skew_ms:0}),{mode:0o600})
 await new FileProjectionConsumerStateStore(files.state_file,files.state_key_file,{anchorPath:files.anchor_file,anchorKeyPath:files.anchor_key_file,allowBootstrap:false}).enroll({create:true})
 await new RedisRuntimeConfigProjection(redis,'dev',signer,verifier).publish(snapshot,null)
 const observe=async()=>redis.set(sourceObservationKey('dev'),await signSourceObservation(snapshot,Date.now(),signer))
 await observe()
 await writeFile(join(dir,'bootstrap.json'),JSON.stringify({schema:'alloyium.mcp.tunnel.bootstrap.v1',redis_url:redisURL,deployment_id:'dev',subject:SUBJECT,source_observation_required:true,...files}),{mode:0o600})
 console.log('SYNTHETIC_SIGNED_CONFIG_READY')
 const timer=setInterval(()=>observe().catch(()=>{}),1000)
 await new Promise<void>(resolve=>{process.once('SIGTERM',resolve);process.once('SIGINT',resolve)})
 clearInterval(timer);redis.close()
}
main().catch((error)=>{console.error('synthetic_config_fixture_failed',String(error?.message).slice(0,200));process.exitCode=1})
