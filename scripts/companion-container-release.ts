import { retrievePublishedPayload, publishComposeCompletion } from '../src/companion/companion_container_release.ts'
import { packageWriterAuthFromEnv } from '../src/companion/companion_registry_auth.ts'

if (import.meta.main) {
  const writer = packageWriterAuthFromEnv(process.env)
  const [action, directory, image] = process.argv.slice(2)
  if (action === 'retrieve' && directory && image) {
    const manifest = await retrievePublishedPayload(process.env.COMPANION_SOURCE_SHA!, image, directory, writer)
    process.stdout.write(manifest ? 'completed\n' : 'missing\n')
  } else if (action === 'complete' && directory && image) {
    process.stdout.write(`${JSON.stringify(await publishComposeCompletion(directory, image, writer))}\n`)
  } else throw new Error('companion_argument_invalid')
}
