// SPDX-License-Identifier: AGPL-3.0-only
import { expect, test } from 'bun:test'
import { readFile } from 'node:fs/promises'
import { parseDocument } from 'yaml'
import { settingsSchema, deploymentSchema } from './adapter.ts'
test('the native settings proposal and dedicated Authentik blueprint use the final AgentGate binding',async()=>{
 const proposal=JSON.parse(await readFile(new URL('../deployment/settings.proposed-v1.json',import.meta.url),'utf8'))
 expect(settingsSchema.parse(proposal).public_url).toBe('https://gateway.example.invalid')
 expect(proposal.oidc_issuer).toBe('https://login.example.invalid/application/o/agentgate/')
 const text=await readFile(new URL('../deployment/authentik-agentgate-v1.yaml',import.meta.url),'utf8')
 const document=parseDocument(text,{customTags:[{tag:'!Find',collection:'seq',resolve:(value:any)=>value},{tag:'!KeyOf',resolve:(value:any)=>value}] as any})
 expect(document.errors).toEqual([])
 const blueprint=document.toJS(),entries=blueprint.entries
 expect(blueprint.version).toBe(1)
 expect(entries.filter((e:any)=>e.model==='authentik_core.group').map((e:any)=>e.identifiers.name)).toEqual(['AgentGate Editors','AgentGate Approvers','AgentGate Auditors'])
 const provider=entries.find((e:any)=>e.id==='agentgate-provider').attrs
 expect(provider.client_type).toBe('confidential');expect(provider.issuer_mode).toBe('per_provider')
 expect(provider._redirect_uris).toBeUndefined();expect(provider.redirect_uris).toEqual([{matching_mode:'strict',url:'https://gateway.example.invalid/auth/callback'}])
 expect(provider.client_secret).toBeUndefined();expect(provider.include_claims_in_id_token).toBe(true)
 expect(entries.find((e:any)=>e.id==='agentgate-identity').attrs.expression).toContain('"actor_kind": "human" if user_type in ("internal", "external") else "service"')
 expect(entries.find((e:any)=>e.model==='authentik_core.application').identifiers.slug).toBe('agentgate')
})

import { artifactDigestsFlag, runCommand } from '../../../scripts/runtime-config.ts'
test('the CLI adds one artifact and retains every unrelated mapping',async()=>{
 const existing={'existing-core-image':'c'.repeat(64)},added={'agentgate-control-image':'a'.repeat(64)}
 let received:any
 const admin:any={inspectProjection:async()=>({active_revision:19}),inspect:async()=>({metadata:{artifact_digests:existing}}),begin:async(_request:any,input:any)=>{received=input;return {revision:20,parent_revision:19,state:'draft'}}}
 await runCommand(admin,{} as any,'dev','revision','begin',new Map([['artifact-digests-json',JSON.stringify(added)]]))
 expect(received.artifact_digests).toEqual({...existing,...added})
 admin.begin=async()=>({revision:21,parent_revision:20,state:'draft'})
 await expect(runCommand(admin,{} as any,'dev','revision','begin',new Map([['artifact-digests-json',JSON.stringify(added)]]))).rejects.toThrow('active_revision_changed')
 for(const raw of ['null','[]','{"x":"latest"}','{"bad key":"'+ 'a'.repeat(64)+'"}']) expect(()=>artifactDigestsFlag(new Map([['artifact-digests-json',raw]]))).toThrow('bad_artifact_digests')
})

test('a deployment artifact reference cannot select a different registry or repository',()=>{
 const value={schema:'agentgate.control.deployment.v1',image_artifact:'agentgate-control-image',host_bind:'127.0.0.1',host_port:8930,volume_name:'agentgate-test-data'}
 for(const patch of [{image_artifact:'other-image'},{repository:'other.example/repo'},{registry:'other.example'},{image:'other.example/repo@sha256:'+'a'.repeat(64)}]) expect(()=>deploymentSchema.parse({...value,...patch})).toThrow()
})
