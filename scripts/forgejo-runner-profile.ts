import { openTunnelBootstrap } from '../src/companion/tunnel_bootstrap.ts'
import { renderRunnerBundle, verifiedRunnerProfile } from '../src/forgejo/forgejo_runner_profile.ts'

/** Render only. Root owns installation, registration and startup. */
async function main() {
  const file = process.env.RUNTIME_CONFIG_BOOTSTRAP_FILE
  if (!file || process.argv.length !== 2) throw new Error('runner_profile_bootstrap_required')
  const opened = await openTunnelBootstrap(file, undefined, { requireLiveSourceObservation: true })
  try {
    console.log(JSON.stringify(renderRunnerBundle(await verifiedRunnerProfile(opened.resolver, opened.subject)), null, 2))
  } finally { opened.redis.close() }
}
main().catch(() => { console.error('runner_profile_render_failed'); process.exitCode = 1 })
