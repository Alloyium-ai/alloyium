import {readFileSync} from 'node:fs'
import {pathToFileURL} from 'node:url'

/** Compare the resolved model, not a restatement of the renderer's template. */
export function validateVoiceCompose(expected,resolved,image){
  const source=expected?.services?.assistant,actual=resolved?.services?.assistant
  if(!source||!actual)throw new Error('voice_compose_service_missing')
  const sorted=value=>[...(Array.isArray(value)?value:[value])].sort()
  if(JSON.stringify(sorted(source.tmpfs))!==JSON.stringify(sorted(actual.tmpfs)))throw new Error('voice_compose_scratch_options_changed')
  if(source.user!==actual.user||actual.read_only!==true||JSON.stringify(sorted(source.cap_drop))!==JSON.stringify(sorted(actual.cap_drop))||JSON.stringify(sorted(source.security_opt))!==JSON.stringify(sorted(actual.security_opt)))throw new Error('voice_compose_security_changed')
  if(image){
    const config=(Array.isArray(image)?image[0]:image)?.Config
    const temporary=config?.Env?.find(value=>value.startsWith('TMPDIR='))?.slice('TMPDIR='.length)
    if(config?.User!==source.user||!temporary||!source.tmpfs.some(value=>value.startsWith(temporary+':')))throw new Error('voice_compose_image_abi_mismatch')
  }
  return {status:'verified',resolved_options:true,image_abi:!!image}
}

if(process.argv[1]&&import.meta.url===pathToFileURL(process.argv[1]).href){
  const [expected,resolved,image]=process.argv.slice(2)
  if(!expected||!resolved)throw new Error('voice_compose_check_arguments_required')
  console.log(JSON.stringify(validateVoiceCompose(JSON.parse(readFileSync(expected)),JSON.parse(readFileSync(resolved)),image?JSON.parse(readFileSync(image)):undefined)))
}
