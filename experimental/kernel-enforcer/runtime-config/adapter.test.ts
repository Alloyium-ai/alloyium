// SPDX-License-Identifier: AGPL-3.0-only
import { expect, test } from 'bun:test'
import { chmod, mkdtemp, rm } from 'node:fs/promises'
import { join } from 'node:path'
import { tmpdir } from 'node:os'
import { RuntimeConfigResolver, validateRuntimeConfigSnapshot, validateNonSecretValue, type RuntimeConfigSnapshot } from '../../../src/runtime/runtime_config_plane.ts'
import { Ed25519ProjectionSigner, Ed25519ProjectionVerifier, RedisRuntimeConfigProvider, RedisRuntimeConfigProjection, type RuntimeConfigRedis } from '../../../src/runtime/runtime_config_projection.ts'
import { FileProjectionConsumerStateStore } from '../../../src/runtime/runtime_config_consumer.ts'
import { signSourceObservation, sourceObservationKey } from '../../../src/runtime/runtime_config_source_observation.ts'
import { SUBJECT, TARGET, SETTINGS_KEY, DEPLOYMENT_KEY, renderDeployment, verifiedSettings, settingsSchema, deploymentSchema } from './adapter.ts'

export const settings = { schema: 'agentgate.control.settings.v1', public_url: 'https://gateway.example.invalid', oidc_issuer: 'https://login.example.invalid/application/o/agentgate/', oidc_client_id: 'agentgate', group_roles: { 'Example Admins': ['admin'], 'Example Users': ['viewer'] }, listen: '0.0.0.0:8930', session_seconds: 1800 }
class Redis implements RuntimeConfigRedis {
 values = new Map<string,string>(); unavailable=false
 async get(key:string) { if(this.unavailable) throw new Error('unavailable'); return this.values.get(key)??null }
 async send(_cmd:string,args:string[]) { this.values.set(args[3]!,args[5]!);this.values.set(args[2]!,args[6]!);return 'activated' }
}
test('AgentGate verifies signed current source, binding, durable rollback floor and restart',async()=>{
 const dir=await mkdtemp(join(tmpdir(),'agentgate-config-'));await chmod(dir,0o700)
 try {
  let now=Date.now();const start=now
  const keys=await crypto.subtle.generateKey({name:'Ed25519'},true,['sign','verify']) as CryptoKeyPair
  const signer=new Ed25519ProjectionSigner('fixture',keys.privateKey),verifier=new Ed25519ProjectionVerifier(new Map([['fixture',keys.publicKey]])),redis=new Redis()
  const state=()=>new FileProjectionConsumerStateStore(join(dir,'state'),join(dir,'key'),{allowBootstrap:false})
  await state().enroll({create:true})
  const snapshot:RuntimeConfigSnapshot={schema:'alloyium.runtime-config.v1',deployment_id:'dev',revision:1,parent_revision:null,committed_at:new Date(now-10000).toISOString(),publication:{actor_id:'fixture',reason:'synthetic test',request_id:crypto.randomUUID(),artifact_digests:{'existing-core-image':'c'.repeat(64),'agentgate-control-image':'a'.repeat(64)},source_commit:'b'.repeat(40)},freshness:{authorization_stale_after_ms:1000,configuration_stale_after_ms:2000},migration:{project_registry:'store',surfaces:{}},projects:[],acl_rules:[],config:[{entry_id:'agentgate-settings',key:SETTINGS_KEY,subject_pattern:SUBJECT,target_pattern:TARGET,value:settings,provenance:{actor_id:'fixture',reason:'synthetic test',recorded_at:new Date(now).toISOString()}}]}
  const projection=new RedisRuntimeConfigProjection(redis,'dev',signer,verifier,()=>now)
  await projection.publish(snapshot,null)
  const old=new Map(redis.values)
  const resolver=()=>new RuntimeConfigResolver(new RedisRuntimeConfigProvider(redis,'dev',verifier,state(),()=>now),{requireLiveSourceObservation:true,nowMs:()=>now})
  const read=()=>verifiedSettings(resolver(),SUBJECT,'dev',now)
  await expect(read()).rejects.toThrow()
  redis.values.set(sourceObservationKey('dev'),await signSourceObservation(snapshot,now,signer))
  expect((await read()).settings.public_url).toBe(settings.public_url)
  const deployment={entry_id:'agentgate-deployment',key:DEPLOYMENT_KEY,subject_pattern:SUBJECT,target_pattern:TARGET,value:{schema:'agentgate.control.deployment.v1',image_artifact:'agentgate-control-image',host_bind:'127.0.0.1',host_port:8930,volume_name:'agentgate-test-data'},provenance:snapshot.config[0]!.provenance}
  // Rendering tests use a separate same-revision provider to preserve the signed source proof.
  const renderSnapshot={...snapshot,config:[...snapshot.config,deployment]}
  const renderRedis=new Redis();await new RedisRuntimeConfigProjection(renderRedis,'dev',signer,verifier,()=>now).publish(renderSnapshot,null)
  renderRedis.values.set(sourceObservationKey('dev'),await signSourceObservation(renderSnapshot,now,signer))
  const renderResolver=new RuntimeConfigResolver(new RedisRuntimeConfigProvider(renderRedis,'dev',verifier,undefined,()=>now),{requireLiveSourceObservation:true,nowMs:()=>now})
  const rendered=await renderDeployment(renderResolver,SUBJECT,'dev')
  expect(rendered.services.control.image).toBe('forge.example.invalid/sample-owner/alloyium-policy-control@sha256:'+'a'.repeat(64))
  expect(rendered.services.control.labels['agentgate.config.source.commit']).toBe('b'.repeat(40))
  const invalidArtifact={...renderSnapshot,publication:{...renderSnapshot.publication,artifact_digests:{...renderSnapshot.publication.artifact_digests,'agentgate-control-image':'invalid'}}}
  expect(validateRuntimeConfigSnapshot(invalidArtifact).length).toBeGreaterThan(0)
  const withoutArtifact={...renderSnapshot,publication:{...renderSnapshot.publication,artifact_digests:{'existing-core-image':'c'.repeat(64)}}}
  const missingRedis=new Redis();await new RedisRuntimeConfigProjection(missingRedis,'dev',signer,verifier,()=>now).publish(withoutArtifact,null)
  missingRedis.values.set(sourceObservationKey('dev'),await signSourceObservation(withoutArtifact,now,signer))
  const missingResolver=new RuntimeConfigResolver(new RedisRuntimeConfigProvider(missingRedis,'dev',verifier,undefined,()=>now),{requireLiveSourceObservation:true,nowMs:()=>now})
  await expect(renderDeployment(missingResolver,SUBJECT,'dev')).rejects.toThrow('artifact_invalid')
  await expect(verifiedSettings(resolver(),'foreign','dev',now)).rejects.toThrow('binding')
  await expect(verifiedSettings(resolver(),SUBJECT,'prod',now)).rejects.toThrow('binding')
  const valid=new Map(redis.values)
  const source=JSON.parse(redis.values.get(sourceObservationKey('dev'))!);source.payload.observed_at_ms++
  redis.values.set(sourceObservationKey('dev'),JSON.stringify(source));await expect(read()).rejects.toThrow()
  redis.values= new Map(valid);now=start+1000;await expect(read()).rejects.toThrow()
  now=start;redis.unavailable=true;await expect(read()).rejects.toThrow();redis.unavailable=false
  redis.values=new Map(valid)
  expect((await read()).revision).toBe(1)
  const second={...snapshot,revision:2,parent_revision:1,committed_at:new Date(now).toISOString(),config:snapshot.config.map(e=>({...e,value:{...settings,group_roles:{'Example Users':['auditor']}}}))}
  await projection.publish(second,1);redis.values.set(sourceObservationKey('dev'),await signSourceObservation(second,now,signer))
  expect((await read()).settings.group_roles).toEqual({'Example Users':['auditor']})
  redis.values=new Map(old);redis.values.set(sourceObservationKey('dev'),await signSourceObservation(snapshot,now,signer))
  await expect(read()).rejects.toThrow()
 }finally{await rm(dir,{recursive:true,force:true})}
})
test('settings and deployment schemas reject malformed or mutable inputs',()=>{
 expect(settingsSchema.parse(settings).session_seconds).toBe(1800)
 for(const patch of [{public_url:'http://gateway.example.invalid'},{public_url:'https://gateway.example.invalid/path'},{group_roles:{unknown:['owner']}},{session_seconds:0},{listen:'0.0.0.0:99999'},{oidc_client_id:null},{extra:true}]) expect(()=>settingsSchema.parse({...settings,...patch})).toThrow()
 const plan={schema:'agentgate.control.deployment.v1',image_artifact:'agentgate-control-image',host_bind:'127.0.0.1',host_port:8930,volume_name:'agentgate-dev-data'}
 expect(deploymentSchema.parse(plan)).toEqual(plan)
 for(const patch of [{image_artifact:'other-image'},{host_bind:'0.0.0.0'},{host_port:80},{volume_name:'other-service'}]) expect(()=>deploymentSchema.parse({...plan,...patch})).toThrow()
})

test('existing publication metadata accepts public artifacts without weakening secret rejection',()=>{
 const image='forge.example.invalid/sample-owner/alloyium-policy-control@sha256:'+'a'.repeat(64)
 expect(validateNonSecretValue({image,source_commit:'b'.repeat(40)},'old')).toHaveLength(2)
 expect(validateNonSecretValue({image_artifact:'agentgate-control-image'},'compatible')).toEqual([])
 expect(validateNonSecretValue({private_key:'a'.repeat(64)},'secret').length).toBeGreaterThan(0)
 expect(validateNonSecretValue({image:'Bearer abcdefghijklmnopqrstuvwxyz'},'secret').length).toBeGreaterThan(0)
})
