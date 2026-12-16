import { mkdir,readFile,writeFile,copyFile } from 'node:fs/promises'
import { resolve,join } from 'node:path'
import { createHash } from 'node:crypto'
import { z } from 'zod'
import { voicePolicySchema } from '../operator_voice/policy.ts'
import { deploymentSchema } from '../operator_voice/deployment.ts'

/** Produce an allowlisted image context with no checkout, credentials, or untracked files. */
export async function voiceArtifact(destination:string,source:string):Promise<void>{
  if(!/^[a-f0-9]{40}$/.test(source))throw new Error('voice_source_sha_required')
  const root=resolve(import.meta.dir,'..')
  await mkdir(join(destination,'deployment'),{recursive:true})
  await mkdir(join(destination,'config'),{recursive:true})
  const result=await Bun.build({entrypoints:[join(root,'operator_voice/main.ts')],outdir:destination,naming:'main.js',target:'bun',minify:false,sourcemap:'none'})
  if(!result.success)throw new Error('voice_bundle_failed')
  const policy=JSON.stringify(z.toJSONSchema(voicePolicySchema,{unrepresentable:'any'}),null,2)
  const deployment=JSON.stringify(z.toJSONSchema(deploymentSchema,{unrepresentable:'any'}),null,2)
  await writeFile(join(destination,'deployment/policy.schema.json'),policy)
  await writeFile(join(destination,'deployment/compose.schema.json'),deployment)
  await copyFile(join(root,'operator_voice/image/Dockerfile'),join(destination,'Dockerfile'))
  // The shared A2A module loads this reviewed source asset even outside Codex workers.
  await copyFile(join(root,'config/codex-model-defaults.json'),join(destination,'config/codex-model-defaults.json'))
  await copyFile(join(root,'scripts/operator-voice-registry-proof.mjs'),join(destination,'deployment/registry-proof.mjs'))
  await copyFile(join(root,'docs/specs/operator-voice-assistant.md'),join(destination,'deployment/CONTRACT.md'))
  await copyFile(join(root,'docs/runbooks/operator-voice-assistant.md'),join(destination,'deployment/RUNBOOK.md'))
  const files=['main.js','Dockerfile','config/codex-model-defaults.json','deployment/policy.schema.json','deployment/compose.schema.json','deployment/CONTRACT.md','deployment/RUNBOOK.md','deployment/registry-proof.mjs']
  const hashes=Object.fromEntries(await Promise.all(files.map(async file=>[file,createHash('sha256').update(await readFile(join(destination,file))).digest('hex')])))
  await writeFile(join(destination,'deployment/manifest.json'),JSON.stringify({schema:'alloyium.operator-voice.artifact.v1',source,files:hashes},null,2))
}
if(import.meta.main){const [destination,source]=process.argv.slice(2);if(!destination||!source)throw new Error('voice_artifact_arguments_required');await voiceArtifact(resolve(destination),source)}
